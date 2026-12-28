"""
src/ingestion/ingest_batch.py
-----------------------------
Well-Architected Bronze Batch Ingestion Engine:
- Reliability: Explicit RAW_EVENT_SCHEMA, PERMISSIVE DLQ with error reasons, idempotent partition overwrite.
- Performance: Single-pass persist when DLQ is enabled, sortWithinPartitions by event_timestamp, ZSTD Parquet.
- Cost Optimization: Optional --cleanup-source to reclaim scratch NVMe space after successful Iceberg commit.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import urllib.request

import click
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

from src.common.config import load_lakehouse_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session
from src.ingestion.schemas import RAW_EVENT_SCHEMA

logger = get_logger(__name__)


def download_file_ephemeral(url: str, target_dir: str) -> str:
    filename = os.path.basename(url)
    local_path = os.path.join(target_dir, filename)
    logger.info(f"Downloading {url} -> {local_path}")
    urllib.request.urlretrieve(url, local_path)
    return local_path


def resolve_source(source: str, target_dir: str) -> tuple[str, bool]:
    if source.startswith(("http://", "https://")):
        local_path = download_file_ephemeral(source, target_dir)
        return local_path, True

    cleaned_path = source[7:] if source.startswith("file://") else source
    if os.path.exists(cleaned_path):
        logger.info(f"Using local file source: {cleaned_path}")
        return os.path.abspath(cleaned_path), False

    raise FileNotFoundError(
        f"Source '{source}' is neither a reachable remote URL nor an existing local file."
    )


def read_raw_stream(spark: SparkSession, file_path: str) -> DataFrame:
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(RAW_EVENT_SCHEMA)
        .load(file_path)
    )


def split_clean_and_dlq(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Split records into clean dataset and Dead Letter Queue (DLQ) with explicit error reasons.
    """
    error_reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(F.col("user_id").isNull(), F.lit("NULL_USER_ID"))
        .when(F.col("event_time").isNull(), F.lit("NULL_EVENT_TIME"))
        .when(F.col("event_type").isNull(), F.lit("NULL_EVENT_TYPE"))
        .when(F.col("price").isNotNull() & (F.col("price") < 0), F.lit("NEGATIVE_PRICE"))
    )

    tagged = df.withColumn("_error_reason", error_reason)
    dlq_df = tagged.filter(F.col("_error_reason").isNotNull())
    clean_df = tagged.filter(F.col("_error_reason").isNull()).drop(
        "_corrupt_record", "_error_reason"
    )
    return clean_df, dlq_df


def enrich_and_sort(df: DataFrame, batch_tag: str, num_partitions: int | None = None) -> DataFrame:
    """
    Parse event timestamps, attach Bronze audit metadata, and optimize file layout for Iceberg.
    """
    enriched_df = (
        df.withColumn(
            "event_timestamp",
            F.to_timestamp(F.col("event_time"), "yyyy-MM-dd HH:mm:ss z"),
        )
        .filter(F.col("event_timestamp").isNotNull())
        .drop("event_time")
        .withColumn("_source_batch", F.lit(batch_tag))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    if num_partitions and num_partitions > 0:
        return enriched_df.repartitionByRange(
            num_partitions, "event_timestamp"
        ).sortWithinPartitions("event_timestamp")
    return enriched_df.sortWithinPartitions("event_timestamp")


def _qualify_table_name(table_name: str, default_catalog: str = "lakehouse") -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{default_catalog}.{table_name}"
    return f"{default_catalog}.lakehouse.{table_name}"


def ensure_iceberg_table_exists(
    spark: SparkSession, table_name: str, df: DataFrame, catalog_name: str = "lakehouse"
) -> str:
    """
    Ensure namespace and Iceberg v2 Bronze table (ZSTD, partitioned by days(event_timestamp)) exist.
    """
    qualified = _qualify_table_name(table_name, catalog_name)
    namespace = ".".join(qualified.split(".")[:-1])
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    if not spark.catalog.tableExists(qualified):
        logger.info(f"Creating Iceberg v2 table {qualified}...")
        (
            df.limit(0)
            .writeTo(qualified)
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .tableProperty("write.metadata.delete-after-commit.enabled", "true")
            .partitionedBy(F.days("event_timestamp"))
            .create()
        )
    return qualified


def write_to_iceberg_idempotent(df: DataFrame, qualified_table: str) -> None:
    """
    Idempotent Iceberg write using dynamic partition overwrite (safe for re-runs & backfills).
    """
    logger.info(f"Committing idempotent partition overwrite to Iceberg table: {qualified_table}")
    df.writeTo(qualified_table).overwritePartitions()


def write_to_dlq(df: DataFrame, dlq_dir: str, batch_tag: str) -> int:
    """
    Write quarantined malformed records to MinIO S3A DLQ as ZSTD Parquet (idempotent per batch).
    """
    dlq_target = f"{dlq_dir.rstrip('/')}/batch={batch_tag}"
    count = df.count()
    if count > 0:
        logger.warning(f"Routing {count} malformed records to DLQ: {dlq_target}")
        (
            df.withColumn("_quarantined_at", F.current_timestamp())
            .write.format("parquet")
            .option("compression", "zstd")
            .mode("overwrite")
            .save(dlq_target)
        )
    else:
        logger.info(f"Zero malformed records detected for batch={batch_tag}")
    return count


@click.command(help="Idempotent Bronze Batch Ingestion Engine for Apache Iceberg Lakehouse.")
@click.option(
    "-s",
    "--source",
    "--url",
    "sources",
    multiple=True,
    required=True,
    help="Remote URL(s) or local file path(s) to .csv.gz files.",
)
@click.option(
    "--table-name",
    default=None,
    help="Target Iceberg table identifier (default from lakehouse_config.yaml).",
)
@click.option(
    "--warehouse-path",
    default=None,
    help="MinIO S3A Iceberg warehouse root (default from lakehouse_config.yaml).",
)
@click.option(
    "--dlq-dir",
    default=None,
    help="MinIO S3A Dead Letter Queue directory (default from lakehouse_config.yaml).",
)
@click.option(
    "--enable-dlq",
    is_flag=True,
    default=True,
    show_default=True,
    help="Quarantine invalid records to DLQ directory (single-pass cached).",
)
@click.option(
    "--cleanup-source",
    is_flag=True,
    default=False,
    help="Delete local scratch file after successful Iceberg commit (Cost Optimization).",
)
@click.option(
    "--partitions",
    default=8,
    type=int,
    show_default=True,
    help="Target output partitions per batch.",
)
def run(
    sources: tuple[str, ...],
    table_name: str | None,
    warehouse_path: str | None,
    dlq_dir: str | None,
    enable_dlq: bool,
    cleanup_source: bool,
    partitions: int,
) -> None:
    lh_cfg = load_lakehouse_config()
    resolved_table = table_name or lh_cfg.get("tables", {}).get(
        "bronze_events", "lakehouse.bronze_events"
    )
    resolved_warehouse = warehouse_path or lh_cfg.get("storage", {}).get("warehouse_path")
    resolved_dlq = dlq_dir or lh_cfg.get("storage", {}).get(
        "dlq_path", "s3a://ecommerce-lakehouse/dlq"
    )
    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")

    logger.info(f"Starting Bronze ingestion for {len(sources)} source(s) -> {resolved_table}")
    spark = get_spark_session(
        app_name="ecommerce-bronze-ingestion", warehouse_path=resolved_warehouse
    )

    try:
        for source in sources:
            batch_tag = os.path.basename(source).replace(".", "_")
            scratch_dir = tempfile.mkdtemp(prefix="spark_scratch_")
            is_ephemeral = False
            local_file = ""

            try:
                local_file, is_ephemeral = resolve_source(source, scratch_dir)
                raw_df = read_raw_stream(spark, local_file)

                if enable_dlq:
                    # Single-pass read cached to disk/memory so clean + DLQ avoid re-reading gzip
                    raw_df.persist(StorageLevel.MEMORY_AND_DISK)

                try:
                    clean_df, dlq_df = split_clean_and_dlq(raw_df)
                    if enable_dlq:
                        write_to_dlq(dlq_df, resolved_dlq, batch_tag)

                    prepared_df = enrich_and_sort(clean_df, batch_tag, num_partitions=partitions)
                    qualified_table = ensure_iceberg_table_exists(
                        spark, resolved_table, prepared_df, catalog_name=catalog_name
                    )
                    write_to_iceberg_idempotent(prepared_df, qualified_table)
                    logger.info(f"Successfully committed Bronze batch: {source}")
                finally:
                    if enable_dlq:
                        raw_df.unpersist()

                if cleanup_source and not is_ephemeral and os.path.exists(local_file):
                    logger.info(f"Reclaiming scratch disk space: removing {local_file}")
                    os.remove(local_file)

            finally:
                if is_ephemeral and os.path.exists(scratch_dir):
                    shutil.rmtree(scratch_dir, ignore_errors=True)
                elif os.path.exists(scratch_dir) and not os.listdir(scratch_dir):
                    shutil.rmtree(scratch_dir, ignore_errors=True)
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    run()
