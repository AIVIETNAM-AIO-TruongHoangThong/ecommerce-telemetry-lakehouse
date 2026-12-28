"""
orchestration/dagster_project/definitions.py
--------------------------------------------
Dagster Definitions entry point: registers Medallion Lakehouse assets, jobs, and weekly maintenance schedule.
"""

from dagster import AssetSelection, Definitions, ScheduleDefinition, define_asset_job

from orchestration.dagster_project.assets import (
    bronze_events,
    gbt_conversion_model,
    gold_dbt_marts,
    gold_session_predictions,
    iceberg_table_maintenance,
    raw_telemetry_file,
    silver_events,
)

maintenance_job = define_asset_job(
    name="weekly_iceberg_maintenance_job",
    selection=AssetSelection.assets(iceberg_table_maintenance),
)

weekly_maintenance_schedule = ScheduleDefinition(
    job=maintenance_job,
    cron_schedule="0 3 * * 0",  # Every Sunday at 03:00 UTC
)

ml_refresh_job = define_asset_job(
    name="gold_and_ml_refresh_job",
    selection=AssetSelection.assets(
        gold_dbt_marts,
        gbt_conversion_model,
        gold_session_predictions,
    ),
)

defs = Definitions(
    assets=[
        raw_telemetry_file,
        bronze_events,
        silver_events,
        gold_dbt_marts,
        gbt_conversion_model,
        gold_session_predictions,
        iceberg_table_maintenance,
    ],
    jobs=[maintenance_job, ml_refresh_job],
    schedules=[weekly_maintenance_schedule],
)
