"""
orchestration/dagster_project/assets.py
---------------------------------------
Software-Defined Assets for the E-Commerce Telemetry Lakehouse:
- Monthly partitioned Bronze ingestion -> Silver sessionization
- Gold dbt-trino build & tests (fct_events, mart_ml_features)
- Spark MLlib GBT training -> Out-of-Time evaluation & Iceberg predictions
- Scheduled Apache Iceberg maintenance (compaction + expire_snapshots + orphan cleanup)
"""

import json
import os
import subprocess
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetIn,
    StaticPartitionsDefinition,
    asset,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt_ecommerce"
SCRATCH_DIR = PROJECT_ROOT / "data" / "scratch"

# 7 months of REES46 e-commerce clickstream telemetry (Oct 2019 - Apr 2020)
MONTHLY_PARTITIONS = StaticPartitionsDefinition(
    [
        "2019-Oct",
        "2019-Nov",
        "2019-Dec",
        "2020-Jan",
        "2020-Feb",
        "2020-Mar",
        "2020-Apr",
    ]
)

_MONTH_TO_YYYY_MM = {
    "2019-Oct": "2019-10",
    "2019-Nov": "2019-11",
    "2019-Dec": "2019-12",
    "2020-Jan": "2020-01",
    "2020-Feb": "2020-02",
    "2020-Mar": "2020-03",
    "2020-Apr": "2020-04",
}


_DBT_MONTHLY_WINDOWS = [
    ("2019-10", "2019-10-01 00:00:00 UTC", "2019-11-01 00:00:00 UTC"),
    ("2019-11", "2019-11-01 00:00:00 UTC", "2019-12-01 00:00:00 UTC"),
    ("2019-12", "2019-12-01 00:00:00 UTC", "2020-01-01 00:00:00 UTC"),
    ("2020-01", "2020-01-01 00:00:00 UTC", "2020-02-01 00:00:00 UTC"),
    ("2020-02", "2020-02-01 00:00:00 UTC", "2020-03-01 00:00:00 UTC"),
    ("2020-03", "2020-03-01 00:00:00 UTC", "2020-04-01 00:00:00 UTC"),
    ("2020-04", "2020-04-01 00:00:00 UTC", "2020-05-01 00:00:00 UTC"),
]


def _run_subprocess(
    cmd: list[str], context: AssetExecutionContext, env: dict | None = None
) -> None:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    context.log.info(f"Executing command: {' '.join(cmd)}")
    result = subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        env=merged_env,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.stdout:
        context.log.info(result.stdout[-4000:])
    if result.returncode != 0:
        stderr = result.stderr or ""
        if len(stderr) > 8000:
            # Preserve exception summary lines alongside the tail so Spark stack traces
            # do not hide the root Caused by / Exception header.
            error_lines = [
                line
                for line in stderr.splitlines()
                if any(tok in line for tok in ("Exception", "Error:", "Caused by:", "ERROR"))
            ]
            summary = "\n".join(error_lines[-30:])
            context.log.error(
                f"--- Key error lines ---\n{summary}\n--- stderr tail ---\n{stderr[-5000:]}"
            )
        else:
            context.log.error(stderr)
        raise RuntimeError(f"Command failed (exit {result.returncode}): {' '.join(cmd)}")


@asset(
    partitions_def=MONTHLY_PARTITIONS,
    group_name="acquisition",
    description="Downloads monthly REES46 .csv.gz telemetry file using 16-thread HTTP Range downloader.",
)
def raw_telemetry_file(context: AssetExecutionContext) -> str:
    month = context.partition_key
    target_file = SCRATCH_DIR / f"{month}.csv.gz"
    if target_file.exists():
        context.log.info(f"Reusing existing local file: {target_file}")
        return str(target_file)

    url = f"https://data.rees46.com/datasets/marketplace/{month}.csv.gz"
    _run_subprocess(
        [
            sys.executable,
            str(PROJECT_ROOT / "scripts" / "fast_download.py"),
            "--url",
            url,
            "--output-dir",
            str(SCRATCH_DIR),
        ],
        context,
    )
    return str(target_file)


@asset(
    partitions_def=MONTHLY_PARTITIONS,
    ins={"raw_file_path": AssetIn(key="raw_telemetry_file")},
    group_name="bronze",
    description="Idempotently ingests raw monthly CSV.GZ into Iceberg lakehouse.bronze_events + DLQ.",
)
def bronze_events(context: AssetExecutionContext, raw_file_path: str) -> str:
    _run_subprocess(
        [
            sys.executable,
            "-m",
            "src.ingestion.ingest_batch",
            "--source",
            raw_file_path,
            "--enable-dlq",
        ],
        context,
    )
    return context.partition_key


@asset(
    partitions_def=MONTHLY_PARTITIONS,
    deps=[bronze_events],
    group_name="silver",
    description="Runs PySpark 30-min Window Sessionizer into Iceberg lakehouse.silver_events.",
)
def silver_events(context: AssetExecutionContext) -> str:
    yyyy_mm = _MONTH_TO_YYYY_MM[context.partition_key]
    _run_subprocess(
        [
            sys.executable,
            "-m",
            "src.processing.sessionizer",
            "--month",
            yyyy_mm,
        ],
        context,
    )
    return yyyy_mm


@asset(
    deps=[silver_events],
    group_name="gold",
    description="Executes dbt build on Trino to materialize fct_events and mart_ml_features with data quality tests.",
)
def gold_dbt_marts(context: AssetExecutionContext) -> str:
    profiles_dir = str(DBT_PROJECT_DIR)
    profile_file = DBT_PROJECT_DIR / "profiles.yml"
    template_file = DBT_PROJECT_DIR / "profiles.yml.template"
    if not profile_file.exists() and template_file.exists():
        profile_file.write_text(template_file.read_text(encoding="utf-8"), encoding="utf-8")

    _run_subprocess(
        ["dbt", "deps", "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", profiles_dir],
        context,
    )
    # Process Gold incremental models one SARGable UTC month at a time so Trino uses
    # Iceberg partition pruning and stays comfortably within bounded single-node memory.
    for target_month, month_start, month_end in _DBT_MONTHLY_WINDOWS:
        dbt_vars = json.dumps(
            {
                "target_month": target_month,
                "month_start": month_start,
                "month_end": month_end,
            }
        )
        _run_subprocess(
            [
                "dbt",
                "run",
                "--project-dir",
                str(DBT_PROJECT_DIR),
                "--profiles-dir",
                profiles_dir,
                "--vars",
                dbt_vars,
            ],
            context,
        )
    _run_subprocess(
        ["dbt", "test", "--project-dir", str(DBT_PROJECT_DIR), "--profiles-dir", profiles_dir],
        context,
    )
    return "lakehouse.mart_ml_features"


@asset(
    deps=[gold_dbt_marts],
    group_name="ml",
    description="Trains distributed Spark MLlib GBTClassifier on pre-OOT Gold features and persists to MinIO.",
)
def gbt_conversion_model(context: AssetExecutionContext) -> str:
    _run_subprocess([sys.executable, "-m", "src.ml.train"], context)
    return "gbt_conversion_latest"


@asset(
    deps=[gbt_conversion_model, gold_dbt_marts],
    group_name="ml",
    description="Evaluates OOT conversion performance, detects drift, and writes Iceberg gold_session_predictions.",
)
def gold_session_predictions(context: AssetExecutionContext) -> str:
    _run_subprocess([sys.executable, "-m", "src.ml.evaluate_oot"], context)
    return "lakehouse.gold_session_predictions"


@asset(
    deps=[gold_session_predictions],
    group_name="maintenance",
    description="Runs Apache Iceberg compaction, snapshot expiration, and orphan file cleanup.",
)
def iceberg_table_maintenance(context: AssetExecutionContext) -> str:
    _run_subprocess([sys.executable, "-m", "src.maintenance.iceberg_maintenance"], context)
    return "maintenance_completed"
