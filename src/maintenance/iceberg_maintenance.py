"""
src/maintenance/iceberg_maintenance.py
--------------------------------------
AWS Well-Architected Cost Optimization & Performance Efficiency:
Runs periodic Apache Iceberg maintenance procedures across lakehouse tables:
1. rewrite_data_files (partition-scoped SARGable binpack compaction to prevent Small Files
   degradation and avoid full-table executor OOMs on large multi-month tables)
2. expire_snapshots (reclaim historical metadata/storage beyond retention window)
3. remove_orphan_files (clean up unreferenced files from aborted jobs)
"""

from __future__ import annotations

import datetime as dt
from datetime import UTC, datetime, timedelta
from typing import Any

import click
from pyspark.sql import SparkSession

from src.common.config import load_lakehouse_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session
from src.processing.sessionizer import month_to_utc_bounds

logger = get_logger(__name__)


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


def extract_months_from_partition_rows(rows: list[Any]) -> list[str]:
    """
    Parse distinct 'YYYY-MM' month keys from Iceberg `.partitions` metadata rows.
    Supports identity `data_partition`, `days(event_timestamp)` (`event_timestamp_day`),
    and `month(event_timestamp)` (`event_timestamp_month` epoch-month integers).
    """
    months: set[str] = set()
    for row in rows:
        part = row["partition"] if isinstance(row, dict) or hasattr(row, "__getitem__") else row
        if part is None:
            continue
        part_dict = part.asDict() if hasattr(part, "asDict") else dict(part)

        data_part = part_dict.get("data_partition")
        if isinstance(data_part, str) and len(data_part) >= 7:
            months.add(data_part[:7])

        day_val = part_dict.get("event_timestamp_day")
        if isinstance(day_val, (dt.date, dt.datetime)):
            months.add(f"{day_val.year:04d}-{day_val.month:02d}")

        month_val = part_dict.get("event_timestamp_month")
        if isinstance(month_val, int):
            year = 1970 + (month_val // 12)
            month = (month_val % 12) + 1
            months.add(f"{year:04d}-{month:02d}")

    return sorted(months)


def discover_table_months(
    spark: SparkSession,
    qualified_table: str,
    table_columns: set[str],
) -> list[str]:
    """
    Discover active 'YYYY-MM' partitions strictly from Iceberg's `.partitions` metadata
    table (zero Parquet file scans).
    """
    if "event_timestamp" not in table_columns and "data_partition" not in table_columns:
        return []
    try:
        rows = spark.sql(f"SELECT partition FROM {qualified_table}.partitions").collect()
        return extract_months_from_partition_rows(rows)
    except Exception as exc:
        logger.warning(
            f"Metadata partition discovery unavailable for {qualified_table} ({exc}); "
            "falling back to unfiltered compaction."
        )
        return []


def build_compaction_where_clauses(
    table_columns: set[str],
    months: list[str],
) -> list[str | None]:
    """
    Build SARGable half-open UTC [start, end) or identity partition `where` predicates
    so `rewrite_data_files` compacts one bounded monthly window at a time.
    """
    if not months:
        return [None]

    if "event_timestamp" in table_columns:
        clauses: list[str | None] = []
        for ym in months:
            start_utc, end_utc = month_to_utc_bounds(ym)
            start_str = start_utc.strftime("%Y-%m-%d %H:%M:%S")
            end_str = end_utc.strftime("%Y-%m-%d %H:%M:%S")
            clauses.append(
                f"event_timestamp >= TIMESTAMP '{start_str}' "
                f"AND event_timestamp < TIMESTAMP '{end_str}'"
            )
        return clauses

    if "data_partition" in table_columns:
        return [f"data_partition = '{ym}'" for ym in months]

    return [None]


def maintain_table(
    spark: SparkSession,
    catalog_name: str,
    table_name: str,
    retention_days: int = 7,
    retain_last: int = 5,
    target_file_size_bytes: int = 134217728,
    months: list[str] | None = None,
) -> None:
    qualified = _qualify(table_name, catalog_name)
    if not spark.catalog.tableExists(qualified):
        logger.info(f"Skipping maintenance for non-existent table: {qualified}")
        return

    table_columns = set(spark.table(qualified).columns)
    target_months = (
        list(months) if months else discover_table_months(spark, qualified, table_columns)
    )
    where_clauses = build_compaction_where_clauses(table_columns, target_months)

    cutoff_ts = (datetime.now(UTC) - timedelta(days=retention_days)).strftime("%Y-%m-%d %H:%M:%S")
    for where_pred in where_clauses:
        if where_pred:
            logger.info(
                f"Running partition-scoped Iceberg compaction on {qualified} [{where_pred}]..."
            )
            spark.sql(
                f"""
                CALL {catalog_name}.system.rewrite_data_files(
                    table => '{qualified}',
                    strategy => 'binpack',
                    where => "{where_pred}",
                    options => map('target-file-size-bytes', '{target_file_size_bytes}')
                )
                """
            )
        else:
            logger.info(f"Running Iceberg compaction on {qualified}...")
            spark.sql(
                f"""
                CALL {catalog_name}.system.rewrite_data_files(
                    table => '{qualified}',
                    strategy => 'binpack',
                    options => map('target-file-size-bytes', '{target_file_size_bytes}')
                )
                """
            )

    logger.info(
        f"Expiring snapshots older than {cutoff_ts} (retain_last={retain_last}) on {qualified}..."
    )
    spark.sql(
        f"""
        CALL {catalog_name}.system.expire_snapshots(
            table => '{qualified}',
            older_than => TIMESTAMP '{cutoff_ts}',
            retain_last => {retain_last}
        )
        """
    )

    logger.info(f"Removing orphan files older than {cutoff_ts} on {qualified}...")
    spark.sql(
        f"""
        CALL {catalog_name}.system.remove_orphan_files(
            table => '{qualified}',
            older_than => TIMESTAMP '{cutoff_ts}'
        )
        """
    )
    logger.info(f"Maintenance completed for {qualified}.")


@click.command(
    help="Run Apache Iceberg table maintenance (partition-scoped compaction, expire snapshots, orphan cleanup)."
)
@click.option(
    "--table",
    "tables",
    multiple=True,
    help="Specific Iceberg table(s) to maintain. Defaults to all configured lakehouse tables.",
)
@click.option(
    "--month",
    "months",
    multiple=True,
    help="Optional YYYY-MM partition(s) to compact (auto-discovered from Iceberg metadata when omitted).",
)
@click.option("--retention-days", type=int, default=None, help="Snapshot retention window in days.")
@click.option("--retain-last", type=int, default=None, help="Minimum snapshots to retain.")
def run(
    tables: tuple[str, ...],
    months: tuple[str, ...],
    retention_days: int | None,
    retain_last: int | None,
) -> None:
    lh_cfg = load_lakehouse_config()
    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")
    maint_cfg = lh_cfg.get("maintenance", {})

    resolved_tables = list(tables) if tables else list(lh_cfg.get("tables", {}).values())
    resolved_months = list(months) if months else None
    resolved_days = (
        retention_days
        if retention_days is not None
        else int(maint_cfg.get("snapshot_retention_days", 7))
    )
    resolved_retain = (
        retain_last if retain_last is not None else int(maint_cfg.get("retain_last_snapshots", 5))
    )
    target_bytes = int(maint_cfg.get("target_file_size_bytes", 134217728))

    spark = get_spark_session(app_name="ecommerce-iceberg-maintenance")
    try:
        for tbl in resolved_tables:
            maintain_table(
                spark=spark,
                catalog_name=catalog_name,
                table_name=tbl,
                retention_days=resolved_days,
                retain_last=resolved_retain,
                target_file_size_bytes=target_bytes,
                months=resolved_months,
            )
    finally:
        spark.stop()
        logger.info("Iceberg maintenance finished cleanly.")


if __name__ == "__main__":
    run()
