"""
tests/test_sessionizer.py
-------------------------
Unit tests for PySpark Window Sessionization Engine.
"""

from datetime import datetime

from pyspark.sql import Row

from src.processing.sessionizer import (
    calculate_session_boundaries,
    deduplicate_events,
    evaluate_session_match_rate,
)


class TestSessionizer:
    def test_deduplicate_events_removes_exact_duplicates(self, sample_bronze_events):
        assert sample_bronze_events.count() == 6
        deduped = deduplicate_events(sample_bronze_events)
        assert deduped.count() == 5

    def test_session_split_on_timeout_and_multi_user_isolation(self, sample_bronze_events):
        deduped = deduplicate_events(sample_bronze_events)
        result = calculate_session_boundaries(deduped, timeout_seconds=1800)

        rows = sorted(result.collect(), key=lambda r: (r["user_id"], r["event_timestamp"]))
        u100_rows = [r for r in rows if r["user_id"] == 100]
        u200_rows = [r for r in rows if r["user_id"] == 200]

        # User 100: 2 sessions (10:00 + 10:10 -> 100_1; 10:55 -> 100_2)
        assert [r["computed_session_id"] for r in u100_rows] == ["100_1", "100_1", "100_2"]
        assert [r["event_seq_in_session"] for r in u100_rows] == [1, 2, 1]
        assert u100_rows[0]["idle_seconds"] is None
        assert u100_rows[1]["idle_seconds"] == 600
        assert u100_rows[2]["idle_seconds"] == 2700

        # User 200: independent single session (200_1)
        assert [r["computed_session_id"] for r in u200_rows] == ["200_1", "200_1"]
        assert [r["event_seq_in_session"] for r in u200_rows] == [1, 2]

    def test_single_session_no_gap(self, spark):
        rows = [
            Row(
                event_timestamp=datetime(2019, 10, 1, 9, 0, 0),
                event_type="view",
                product_id=1,
                user_id=42,
                user_session="s-42",
            ),
            Row(
                event_timestamp=datetime(2019, 10, 1, 9, 29, 59),
                event_type="cart",
                product_id=1,
                user_id=42,
                user_session="s-42",
            ),
        ]
        df = spark.createDataFrame(rows)
        result = calculate_session_boundaries(df, timeout_seconds=1800)
        sessions = {r["computed_session_id"] for r in result.collect()}
        assert sessions == {"42_1"}

    def test_evaluate_session_match_rate_perfect_alignment(self, sample_bronze_events):
        deduped = deduplicate_events(sample_bronze_events)
        result = calculate_session_boundaries(deduped, timeout_seconds=1800)
        match_rate = evaluate_session_match_rate(result)
        assert match_rate == 1.0
