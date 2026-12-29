"""
src/processing/sessionizer.py
-----------------------------
Silver Layer Distributed Sessionization Engine (PySpark Window Functions):
1. Deduplicates raw Bronze events by natural composite key.
2. Reconstructs deterministic user sessions using a 30-minute inactivity timeout.
3. Evaluates alignment rate against upstream source user_session UUIDs.
4. Commits idempotently (overwritePartitions) to Iceberg lakehouse.silver_events.
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.common.config import load_lakehouse_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session

logger = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PySpark Distributed Silver Sessionizer")
    parser.add_argument(
        "--input-table",
        type=str,
        default=None,
        help="Source Bronze Iceberg table (default from lakehouse_config.yaml).",
    )
    parser.add_argument(
        "--output-table",
        type=str,
        default=None,
        help="Target Silver Iceberg table (default from lakehouse_config.yaml).",
    )
    parser.add_argument(
        "--month",
        type=str,
        default=None,
        help="Optional YYYY-MM partition filter for incremental/backfill execution (e.g. 2019-10).",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=1800,
        help="Inactivity timeout in seconds triggering a new session (default: 1800).",
    )
    return parser.parse_args(argv)


def month_to_utc_bounds(month: str) -> tuple[datetime, datetime]:
    """
    Convert a 'YYYY-MM' partition string into a half-open UTC interval [start, end)
    so Apache Iceberg can apply hidden partition pruning and file skipping.
    """
    try:
        start = datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC)
    except ValueError as exc:
        raise ValueError(
            f"Invalid month format '{month}'. Expected 'YYYY-MM' (e.g. '2019-10')."
        ) from exc

    next_year = start.year + (1 if start.month == 12 else 0)
    next_month = 1 if start.month == 12 else start.month + 1
    end = datetime(next_year, next_month, 1, tzinfo=UTC)
    return start, end


def filter_month_sargable(df: DataFrame, month: str) -> DataFrame:
    """
    Filter `event_timestamp` using a SARGable half-open UTC range [start, end)
    so Spark/Iceberg pushes predicates down to manifest partition & file bounds.
    """
    start_utc, end_utc = month_to_utc_bounds(month)
    return df.filter(
        (F.col("event_timestamp") >= F.lit(start_utc))
        & (F.col("event_timestamp") < F.lit(end_utc))
    )


def deduplicate_events(df: DataFrame) -> DataFrame:
    """Drop exact duplicate telemetry events on natural composite key."""
    return df.dropDuplicates(["user_id", "event_timestamp", "product_id", "event_type"])


def calculate_session_boundaries(df: DataFrame, timeout_seconds: int = 1800) -> DataFrame:
    """
    Compute deterministic session boundaries using distributed Spark Window functions.

    Produces:
      - idle_seconds: seconds elapsed since previous event for the same user
      - session_index: 1-based monotonic session counter per user
      - computed_session_id: '{user_id}_{session_index}'
      - event_seq_in_session: 1-based event order within computed_session_id
    """
    user_order_window = Window.partitionBy("user_id").orderBy(
        F.col("event_timestamp").asc(),
        F.col("product_id").asc(),
        F.col("event_type").asc(),
    )
    cumulative_window = user_order_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    with_lag = df.withColumn(
        "_prev_event_ts", F.lag("event_timestamp").over(user_order_window)
    ).withColumn(
        "idle_seconds",
        F.unix_timestamp("event_timestamp") - F.unix_timestamp("_prev_event_ts"),
    )

    with_flag = with_lag.withColumn(
        "_session_flag",
        F.when(
            F.col("idle_seconds").isNull() | (F.col("idle_seconds") > F.lit(timeout_seconds)),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )

    with_session = with_flag.withColumn(
        "session_index", F.sum("_session_flag").over(cumulative_window)
    ).withColumn(
        "computed_session_id",
        F.concat(
            F.col("user_id").cast("string"), F.lit("_"), F.col("session_index").cast("string")
        ),
    )

    session_order_window = Window.partitionBy("computed_session_id").orderBy(
        F.col("event_timestamp").asc(),
        F.col("product_id").asc(),
        F.col("event_type").asc(),
    )

    return (
        with_session.withColumn("event_seq_in_session", F.row_number().over(session_order_window))
        .withColumn("_silver_processed_at", F.current_timestamp())
        .drop("_prev_event_ts", "_session_flag")
    )


def evaluate_session_match_rate(df: DataFrame) -> float:
    """
    Compare computed_session_id against raw user_session to measure alignment.
    Returns fraction (0.0 to 1.0) of non-null user_sessions mapping to exactly 1 computed session.
    """
    non_null = df.filter(F.col("user_session").isNotNull())
    per_source_session = non_null.groupBy("user_session").agg(
        F.countDistinct("computed_session_id").alias("distinct_computed")
    )
    stats = per_source_session.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col("distinct_computed") == 1, 1).otherwise(0)).alias("matched"),
    ).collect()[0]

    total = stats["total"] or 0
    matched = stats["matched"] or 0
    return float(matched / total) if total > 0 else 0.0


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


def ensure_silver_table_exists(spark: SparkSession, qualified_table: str, df: DataFrame) -> None:
    namespace = ".".join(qualified_table.split(".")[:-1])
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    if not spark.catalog.tableExists(qualified_table):
        logger.info(f"Creating Iceberg v2 Silver table {qualified_table}...")
        (
            df.limit(0)
            .writeTo(qualified_table)
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .tableProperty("write.metadata.delete-after-commit.enabled", "true")
            .partitionedBy(F.days("event_timestamp"))
            .create()
        )


def run_sessionization(
    spark: SparkSession,
    input_table: str,
    output_table: str,
    timeout_seconds: int = 1800,
    month: str | None = None,
    catalog_name: str = "lakehouse",
) -> float:
    src = _qualify(input_table, catalog_name)
    dst = _qualify(output_table, catalog_name)

    logger.info(f"Reading Bronze events from {src} (month filter={month or 'ALL'})")
    bronze_df = spark.table(src)
    if month:
        bronze_df = filter_month_sargable(bronze_df, month)

    dedup_df = deduplicate_events(bronze_df)
    silver_df = calculate_session_boundaries(dedup_df, timeout_seconds=timeout_seconds)

    ensure_silver_table_exists(spark, dst, silver_df)

    logger.info(f"Writing Silver sessionized events idempotently to {dst}")
    (
        silver_df.sortWithinPartitions("user_id", "event_timestamp")
        .writeTo(dst)
        .overwritePartitions()
    )

    written_df = spark.table(dst)
    if month:
        written_df = filter_month_sargable(written_df, month)
    match_rate = evaluate_session_match_rate(written_df)
    logger.info(f"Silver sessionization completed. Source session match rate: {match_rate:.4f}")
    return match_rate


def main() -> None:
    args = parse_args()
    lh_cfg = load_lakehouse_config()
    tables = lh_cfg.get("tables", {})
    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")

    input_table = args.input_table or tables.get("bronze_events", "lakehouse.bronze_events")
    output_table = args.output_table or tables.get("silver_events", "lakehouse.silver_events")

    spark = get_spark_session(app_name="ecommerce-silver-sessionizer")
    try:
        run_sessionization(
            spark=spark,
            input_table=input_table,
            output_table=output_table,
            timeout_seconds=args.timeout_seconds,
            month=args.month,
            catalog_name=catalog_name,
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
