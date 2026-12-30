"""
src/common/spark_session.py
---------------------------
Config-driven SparkSession builder for Apache Iceberg (REST Catalog) + MinIO S3A.
Aligned with AWS Well-Architected Framework:
- Security: Zero hardcoded MinIO credentials (reads env vars strictly in S3/REST mode).
- Reliability: Iceberg REST Catalog for atomic ACID commits shared with Trino.
- Performance & Sustainability: AQE enabled, ZSTD Parquet compression, pre-baked JAR detection.
"""

from __future__ import annotations

import glob
import os
import sys

from pyspark.sql import SparkSession

from src.common.config import load_lakehouse_config, load_spark_config

# Ensure Spark workers use the same Python executable as the driver
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Avoid conflicting external SPARK_HOME when running inside a uv virtual environment
_spark_home = os.getenv("SPARK_HOME", "")
if _spark_home and not _spark_home.startswith(sys.prefix) and not os.path.exists("/opt/spark/jars"):
    os.environ.pop("SPARK_HOME", None)


def _has_prebaked_iceberg_jars() -> bool:
    search_patterns = ["/opt/spark/jars/iceberg-spark-runtime-*.jar"]
    try:
        import pyspark

        pyspark_jars = os.path.join(
            os.path.dirname(os.path.abspath(pyspark.__file__)),
            "jars",
            "iceberg-spark-runtime-*.jar",
        )
        search_patterns.append(pyspark_jars)
    except Exception:
        pass
    return any(glob.glob(pattern) for pattern in search_patterns)


def get_spark_session(
    app_name: str | None = None,
    warehouse_path: str | None = None,
    minio_endpoint: str | None = None,
    catalog_type: str | None = None,
    rest_uri: str | None = None,
) -> SparkSession:
    """Build and return a configured SparkSession for the Lakehouse."""
    lh_cfg = load_lakehouse_config()
    sp_cfg = load_spark_config()

    storage_cfg = lh_cfg.get("storage", {})
    catalog_cfg = lh_cfg.get("catalog", {})

    resolved_app_name = app_name or sp_cfg.get("app_name", "ecommerce-telemetry-lakehouse")
    resolved_master = sp_cfg.get("master", "local[4]")
    resolved_catalog = catalog_cfg.get("name", "lakehouse")
    resolved_catalog_type = (catalog_type or catalog_cfg.get("type", "rest")).lower()
    resolved_warehouse = warehouse_path or storage_cfg.get(
        "warehouse_path", "s3a://ecommerce-lakehouse/iceberg"
    )
    resolved_endpoint = minio_endpoint or storage_cfg.get("endpoint", "http://minio:9000")
    resolved_rest_uri = rest_uri or catalog_cfg.get("uri", "http://iceberg-rest:8181")
    resolved_region = storage_cfg.get("region", "us-east-1")

    ssl_enabled = (
        "true"
        if resolved_endpoint.startswith("https://")
        else str(storage_cfg.get("ssl_enabled", "false")).lower()
    )

    builder = (
        SparkSession.builder.appName(resolved_app_name)
        .master(resolved_master)
        .config("spark.driver.memory", str(sp_cfg.get("driver_memory", "1536m")))
        .config("spark.executor.memory", str(sp_cfg.get("executor_memory", "4g")))
        .config("spark.memory.fraction", str(sp_cfg.get("memory_fraction", 0.6)))
        .config("spark.memory.storageFraction", str(sp_cfg.get("memory_storage_fraction", 0.2)))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(sp_cfg.get("shuffle_partitions", 128)))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{resolved_catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{resolved_catalog}.type", resolved_catalog_type)
        .config(f"spark.sql.catalog.{resolved_catalog}.warehouse", resolved_warehouse)
        .config("spark.sql.defaultCatalog", resolved_catalog)
    )

    # Pull Maven packages only when not running inside the pre-baked Spark Docker image
    if not _has_prebaked_iceberg_jars():
        packages = sp_cfg.get("packages", [])
        if packages:
            builder = builder.config("spark.jars.packages", ",".join(packages))

    if resolved_catalog_type == "rest":
        access_key = os.getenv("MINIO_ACCESS_KEY")
        secret_key = os.getenv("MINIO_SECRET_KEY")
        if not access_key or not secret_key:
            raise RuntimeError(
                "MINIO_ACCESS_KEY and MINIO_SECRET_KEY environment variables are required "
                "for Iceberg REST + S3A access."
            )

        builder = (
            builder.config(f"spark.sql.catalog.{resolved_catalog}.uri", resolved_rest_uri)
            .config(
                f"spark.sql.catalog.{resolved_catalog}.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO",
            )
            .config(f"spark.sql.catalog.{resolved_catalog}.s3.endpoint", resolved_endpoint)
            .config(f"spark.sql.catalog.{resolved_catalog}.s3.path-style-access", "true")
            .config(f"spark.sql.catalog.{resolved_catalog}.s3.access-key-id", access_key)
            .config(f"spark.sql.catalog.{resolved_catalog}.s3.secret-access-key", secret_key)
            .config(f"spark.sql.catalog.{resolved_catalog}.client.region", resolved_region)
            # Harden Iceberg S3FileIO Apache HTTP pool and retries for multi-task Spark scans
            .config(
                f"spark.sql.catalog.{resolved_catalog}.http-client.apache.max-connections",
                "200",
            )
            .config(
                f"spark.sql.catalog.{resolved_catalog}.http-client.apache.connection-acquisition-timeout-ms",
                "60000",
            )
            .config(f"spark.sql.catalog.{resolved_catalog}.s3.retry.num-retries", "10")
            # Also configure Hadoop S3A for DLQ Parquet and Spark MLlib model persistence
            .config("spark.hadoop.fs.s3a.endpoint", resolved_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl_enabled)
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(str(sp_cfg.get("log_level", "WARN")))
    return spark
