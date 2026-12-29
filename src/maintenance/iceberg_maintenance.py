"""
src/maintenance/iceberg_maintenance.py
--------------------------------------
AWS Well-Architected Cost Optimization & Performance Efficiency:
Runs periodic Apache Iceberg maintenance procedures across lakehouse tables:
1. rewrite_data_files (binpack compaction to prevent Small Files degradation in Trino/Spark)
2. expire_snapshots (reclaim historical metadata/storage beyond retention window)
3. remove_orphan_files (clean up unreferenced files from aborted jobs)
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import click
from pyspark.sql import SparkSession

from src.common.config import load_lakehouse_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session

logger = get_logger(__name__)


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


def maintain_table(
    spark: SparkSession,
    catalog_name: str,
    table_name: str,
    retention_days: int = 7,
    retain_last: int = 5,
    target_file_size_bytes: int = 134217728,
) -> None:
    qualified = _qualify(table_name, catalog_name)
    if not spark.catalog.tableExists(qualified):
        logger.info(f"Skipping maintenance for non-existent table: {qualified}")
        return

    cutoff_ts = (datetime.now(UTC) - timedelta(days=retention_days)).strftime("%Y-%m-%d %H:%M:%S")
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
    help="Run Apache Iceberg table maintenance (compaction, expire snapshots, orphan cleanup)."
)
@click.option(
    "--table",
    "tables",
    multiple=True,
    help="Specific Iceberg table(s) to maintain. Defaults to all configured lakehouse tables.",
)
@click.option("--retention-days", type=int, default=None, help="Snapshot retention window in days.")
@click.option("--retain-last", type=int, default=None, help="Minimum snapshots to retain.")
def run(tables: tuple[str, ...], retention_days: int | None, retain_last: int | None) -> None:
    lh_cfg = load_lakehouse_config()
    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")
    maint_cfg = lh_cfg.get("maintenance", {})

    resolved_tables = list(tables) if tables else list(lh_cfg.get("tables", {}).values())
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
            )
    finally:
        spark.stop()
        logger.info("Iceberg maintenance finished cleanly.")


if __name__ == "__main__":
    run()
