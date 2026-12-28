"""
src/maintenance/register_existing_table.py
------------------------------------------
Zero-Copy Apache Iceberg Table Registration Utility:
Registers an existing Iceberg table on MinIO/S3 (e.g. written earlier with Hadoop Catalog)
into the Iceberg REST Catalog via `CALL lakehouse.system.register_table(...)` without
copying or re-ingesting any data files.
"""

from __future__ import annotations

import re

import click
from pyspark.sql import SparkSession

from src.common.config import load_lakehouse_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session

logger = get_logger(__name__)

_VERSION_PATTERN = re.compile(r"^v(\d+)\.metadata\.json$")
_UUID_METADATA_PATTERN = re.compile(r"^(\d+)-[0-9a-fA-F-]+\.metadata\.json$")


def select_latest_metadata_file(filenames: list[str]) -> str:
    """
    Pick the newest Iceberg metadata JSON filename numerically.
    Supports both Hadoop catalog (`v1.metadata.json`, `v10.metadata.json`) and
    REST/Hive catalog (`00001-<uuid>.metadata.json`) naming conventions.
    """
    candidates: list[tuple[int, str]] = []
    for name in filenames:
        base = name.rsplit("/", 1)[-1]
        m_hadoop = _VERSION_PATTERN.match(base)
        if m_hadoop:
            candidates.append((int(m_hadoop.group(1)), name))
            continue
        m_rest = _UUID_METADATA_PATTERN.match(base)
        if m_rest:
            candidates.append((int(m_rest.group(1)), name))

    if not candidates:
        raise FileNotFoundError("No Iceberg *.metadata.json files found in metadata directory.")

    candidates.sort(key=lambda item: item[0])
    return candidates[-1][1]


def build_register_table_sql(catalog_name: str, qualified_table: str, metadata_file: str) -> str:
    return (
        f"CALL {catalog_name}.system.register_table("
        f"table => '{qualified_table}', "
        f"metadata_file => '{metadata_file}')"
    )


def discover_latest_metadata_uri(spark: SparkSession, table_location: str) -> str:
    """
    Inspect `<table_location>/metadata/` on S3A/MinIO via Hadoop FileSystem:
    1. If `version-hint.text` exists, read its version integer -> `v<N>.metadata.json`.
    2. Otherwise list all `*.metadata.json` files and select the highest version numerically.
    """
    metadata_dir = f"{table_location.rstrip('/')}/metadata"
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    dir_path = jvm.org.apache.hadoop.fs.Path(metadata_dir)
    fs = dir_path.getFileSystem(hadoop_conf)

    hint_path = jvm.org.apache.hadoop.fs.Path(f"{metadata_dir}/version-hint.text")
    if fs.exists(hint_path):
        stream = fs.open(hint_path)
        try:
            reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream))
            hint = reader.readLine()
            if hint and hint.strip().isdigit():
                candidate = f"{metadata_dir}/v{hint.strip()}.metadata.json"
                if fs.exists(jvm.org.apache.hadoop.fs.Path(candidate)):
                    logger.info(f"Resolved latest metadata from version-hint.text: {candidate}")
                    return candidate
        finally:
            stream.close()

    statuses = fs.listStatus(dir_path)
    uris = [str(st.getPath().toString()) for st in statuses]
    latest = select_latest_metadata_file(uris)
    logger.info(f"Discovered latest metadata file by listing: {latest}")
    return latest


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


@click.command(
    help="Zero-copy register an existing MinIO/S3 Iceberg table into the Iceberg REST Catalog."
)
@click.option(
    "--table-name",
    default="lakehouse.bronze_events",
    show_default=True,
    help="Target Iceberg table name in the REST catalog (namespace.table).",
)
@click.option(
    "--table-location",
    default=None,
    help="Existing S3A table root (default: <warehouse_path>/bronze_events).",
)
@click.option(
    "--metadata-file",
    default=None,
    help="Optional explicit S3A URI to a specific v*.metadata.json file.",
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Unregister existing catalog pointer (without purging S3 data) before re-registering.",
)
def run(
    table_name: str,
    table_location: str | None,
    metadata_file: str | None,
    force: bool,
) -> None:
    lh_cfg = load_lakehouse_config()
    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")
    warehouse_path = lh_cfg.get("storage", {}).get(
        "warehouse_path", "s3a://ecommerce-lakehouse/iceberg"
    )

    qualified = _qualify(table_name, catalog_name)
    namespace = ".".join(qualified.split(".")[:-1])
    short_table = qualified.split(".")[-1]
    resolved_location = table_location or f"{warehouse_path.rstrip('/')}/{short_table}"

    spark = get_spark_session(
        app_name="ecommerce-register-existing-iceberg-table",
        warehouse_path=warehouse_path,
    )
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

        if spark.catalog.tableExists(qualified):
            if not force:
                logger.info(
                    f"Table {qualified} is already registered in catalog (pass --force to re-register)."
                )
                return
            logger.warning(
                f"Dropping catalog metadata pointer for {qualified} (keeping S3 data)..."
            )
            spark.sql(f"DROP TABLE {qualified}")

        resolved_metadata = metadata_file or discover_latest_metadata_uri(spark, resolved_location)
        sql = build_register_table_sql(catalog_name, qualified, resolved_metadata)
        logger.info(f"Executing: {sql}")
        spark.sql(sql)

        snapshots_count = spark.sql(f"SELECT COUNT(*) AS c FROM {qualified}.snapshots").collect()[
            0
        ]["c"]
        logger.info(
            f"Successfully registered {qualified} -> {resolved_metadata} ({snapshots_count} snapshot(s))."
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    run()
