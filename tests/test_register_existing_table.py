"""
tests/test_register_existing_table.py
-------------------------------------
Unit tests for zero-copy Iceberg table registration helpers.
"""

import pytest

from src.maintenance.register_existing_table import (
    build_register_table_sql,
    select_latest_metadata_file,
)


def test_select_latest_metadata_file_hadoop_numeric_order():
    files = [
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v1.metadata.json",
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v2.metadata.json",
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v10.metadata.json",
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v9.metadata.json",
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/version-hint.text",
    ]
    assert (
        select_latest_metadata_file(files)
        == "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v10.metadata.json"
    )


def test_select_latest_metadata_file_rest_uuid_format():
    files = [
        "s3a://bucket/tbl/metadata/00001-abc.metadata.json",
        "s3a://bucket/tbl/metadata/00012-def.metadata.json",
        "s3a://bucket/tbl/metadata/00003-ghi.metadata.json",
    ]
    assert select_latest_metadata_file(files) == "s3a://bucket/tbl/metadata/00012-def.metadata.json"


def test_select_latest_metadata_file_raises_when_empty():
    with pytest.raises(FileNotFoundError):
        select_latest_metadata_file(["s3a://bucket/tbl/metadata/version-hint.text"])


def test_build_register_table_sql():
    sql = build_register_table_sql(
        "lakehouse",
        "lakehouse.lakehouse.bronze_events",
        "s3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v7.metadata.json",
    )
    assert sql == (
        "CALL lakehouse.system.register_table("
        "table => 'lakehouse.lakehouse.bronze_events', "
        "metadata_file => 's3a://ecommerce-lakehouse/iceberg/bronze_events/metadata/v7.metadata.json')"
    )
