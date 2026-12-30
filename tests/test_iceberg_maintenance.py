"""
tests/test_iceberg_maintenance.py
---------------------------------
Unit tests for partition-scoped SARGable Apache Iceberg compaction predicates
and zero-scan `.partitions` metadata month extraction.
"""

import datetime as dt

from src.maintenance.iceberg_maintenance import (
    _qualify,
    build_compaction_where_clauses,
    extract_months_from_partition_rows,
)


def test_qualify_three_part_iceberg_identifier():
    assert _qualify("bronze_events", "lakehouse") == "lakehouse.lakehouse.bronze_events"
    assert _qualify("lakehouse.bronze_events", "lakehouse") == "lakehouse.lakehouse.bronze_events"
    assert (
        _qualify("lakehouse.lakehouse.bronze_events", "lakehouse")
        == "lakehouse.lakehouse.bronze_events"
    )


def test_extract_months_from_iceberg_partition_metadata():
    # 2019-10 = (2019 - 1970) * 12 + 9 = 597; 2020-01 = 50 * 12 + 0 = 600
    rows = [
        {"partition": {"event_timestamp_day": dt.date(2019, 12, 15)}},
        {"partition": {"event_timestamp_day": dt.date(2019, 12, 31)}},
        {"partition": {"event_timestamp_month": 597}},
        {"partition": {"event_timestamp_month": 600}},
        {"partition": {"data_partition": "2020-04"}},
    ]
    assert extract_months_from_partition_rows(rows) == [
        "2019-10",
        "2019-12",
        "2020-01",
        "2020-04",
    ]


def test_build_compaction_where_clauses_sargable_timestamp():
    cols = {"event_id", "event_timestamp", "user_id"}
    clauses = build_compaction_where_clauses(cols, ["2019-12", "2020-01"])
    assert clauses == [
        "event_timestamp >= TIMESTAMP '2019-12-01 00:00:00' AND event_timestamp < TIMESTAMP '2020-01-01 00:00:00'",
        "event_timestamp >= TIMESTAMP '2020-01-01 00:00:00' AND event_timestamp < TIMESTAMP '2020-02-01 00:00:00'",
    ]


def test_build_compaction_where_clauses_identity_and_unpartitioned():
    assert build_compaction_where_clauses(
        {"computed_session_id", "data_partition"}, ["2020-02"]
    ) == ["data_partition = '2020-02'"]
    assert build_compaction_where_clauses({"model_version", "roc_auc"}, ["2020-02"]) == [None]
    assert build_compaction_where_clauses({"event_timestamp"}, []) == [None]
