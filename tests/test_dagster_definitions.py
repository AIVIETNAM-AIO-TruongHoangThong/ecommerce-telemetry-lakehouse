"""
tests/test_dagster_definitions.py
---------------------------------
Validates Dagster Software-Defined Asset graph, monthly partition alignment across
Bronze -> Silver -> Gold, and partition-scoped dbt window variable generation.
"""

from dagster import Definitions

from orchestration.dagster_project.assets import MONTHLY_PARTITIONS, build_dbt_month_vars
from orchestration.dagster_project.definitions import defs


def test_dagster_definitions_loadable():
    Definitions.validate_loadable(defs)
    repo = defs.get_repository_def()
    job_names = set(repo.job_names)
    assert "monthly_medallion_job" in job_names
    assert "ml_training_and_oot_job" in job_names
    assert "weekly_iceberg_maintenance_job" in job_names


def test_gold_dbt_marts_shares_monthly_partitions():
    repo = defs.get_repository_def()
    gold_job = repo.get_job("monthly_medallion_job")
    assert gold_job.partitions_def == MONTHLY_PARTITIONS


def test_build_dbt_month_vars_sargable_utc_windows():
    dec_vars = build_dbt_month_vars("2019-12")
    assert dec_vars == {
        "target_month": "2019-12",
        "month_start": "2019-12-01 00:00:00 UTC",
        "month_end": "2020-01-01 00:00:00 UTC",
        "unique_day_start": "2019-12-31 00:00:00 UTC",
    }
