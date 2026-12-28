"""
tests/test_ingestion.py
-----------------------
Unit tests for Bronze ingestion schema validation, DLQ routing, and timestamp enrichment.
"""

from pyspark.sql import Row

from src.ingestion.ingest_batch import enrich_and_sort, split_clean_and_dlq
from src.ingestion.schemas import RAW_EVENT_SCHEMA


def test_split_clean_and_dlq_routes_invalid_records(spark):
    rows = [
        # Valid event
        Row(
            event_time="2019-10-01 00:00:00 UTC",
            event_type="view",
            product_id=1001,
            category_id="1",
            category_code="electronics.smartphone",
            brand="apple",
            price=999.0,
            user_id=501,
            user_session="s1",
            _corrupt_record=None,
        ),
        # Negative price -> DLQ
        Row(
            event_time="2019-10-01 00:01:00 UTC",
            event_type="view",
            product_id=1002,
            category_id="1",
            category_code="electronics.smartphone",
            brand="apple",
            price=-10.0,
            user_id=502,
            user_session="s2",
            _corrupt_record=None,
        ),
        # Corrupt CSV record -> DLQ
        Row(
            event_time="2019-10-01 00:02:00 UTC",
            event_type="view",
            product_id=1003,
            category_id="1",
            category_code="electronics.smartphone",
            brand="apple",
            price=50.0,
            user_id=503,
            user_session="s3",
            _corrupt_record="malformed,csv,line",
        ),
    ]
    df = spark.createDataFrame(rows, schema=RAW_EVENT_SCHEMA)
    clean_df, dlq_df = split_clean_and_dlq(df)

    assert clean_df.count() == 1
    assert "_corrupt_record" not in clean_df.columns
    assert dlq_df.count() == 2

    reasons = {r["product_id"]: r["_error_reason"] for r in dlq_df.collect()}
    assert reasons[1002] == "NEGATIVE_PRICE"
    assert reasons[1003] == "CORRUPT_CSV_RECORD"


def test_enrich_and_sort_parses_timestamp_and_adds_audit_cols(spark):
    rows = [
        Row(
            event_time="2019-10-01 12:30:45 UTC",
            event_type="purchase",
            product_id=1001,
            category_id="1",
            category_code="electronics.smartphone",
            brand="samsung",
            price=500.0,
            user_id=101,
            user_session="s-1",
            _corrupt_record=None,
        )
    ]
    df = spark.createDataFrame(rows, schema=RAW_EVENT_SCHEMA).drop("_corrupt_record")
    enriched = enrich_and_sort(df, batch_tag="2019-Oct_csv_gz", num_partitions=2)

    assert "event_timestamp" in enriched.columns
    assert "event_time" not in enriched.columns
    assert "_source_batch" in enriched.columns
    assert "_ingested_at" in enriched.columns
    first = enriched.first()
    assert first["_source_batch"] == "2019-Oct_csv_gz"
    assert first["event_timestamp"] is not None
