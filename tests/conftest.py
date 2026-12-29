"""
tests/conftest.py
-----------------
Shared session-scoped PySpark fixture and sample DataFrames for Lakehouse tests.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime

import pytest
from pyspark.sql import Row, SparkSession


@pytest.fixture(scope="session")
def spark():
    # Guard against external host SPARK_HOME conflicting with virtualenv PySpark 3.5.1
    spark_home = os.getenv("SPARK_HOME", "")
    if spark_home and not spark_home.startswith(sys.prefix):
        os.environ.pop("SPARK_HOME", None)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    session = (
        SparkSession.builder.appName("ecommerce-lakehouse-test-suite")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def sample_bronze_events(spark):
    """
    Sample Bronze DataFrame with:
    - User 100: 2 events 10 min apart (session 1), then 1 event 45 min later (session 2)
    - User 200: 2 events 5 min apart including a purchase (session 1)
    - Exact duplicate row for User 100 to verify deduplication
    """
    rows = [
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 0, 0),
            event_type="view",
            product_id=1001,
            category_id="2053013555631882655",
            category_code="electronics.smartphone",
            brand="samsung",
            price=499.99,
            user_id=100,
            user_session="sess-u100-a",
        ),
        # Exact duplicate of first event
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 0, 0),
            event_type="view",
            product_id=1001,
            category_id="2053013555631882655",
            category_code="electronics.smartphone",
            brand="samsung",
            price=499.99,
            user_id=100,
            user_session="sess-u100-a",
        ),
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 10, 0),
            event_type="cart",
            product_id=1001,
            category_id="2053013555631882655",
            category_code="electronics.smartphone",
            brand="samsung",
            price=499.99,
            user_id=100,
            user_session="sess-u100-a",
        ),
        # 45 minutes later (> 1800s timeout -> new session)
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 55, 0),
            event_type="view",
            product_id=1002,
            category_id="2053013555631882655",
            category_code="electronics.audio.headphone",
            brand="sony",
            price=199.50,
            user_id=100,
            user_session="sess-u100-b",
        ),
        # Second user (independent sessionization)
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 5, 0),
            event_type="view",
            product_id=2001,
            category_id="2053013555631882699",
            category_code="appliances.kitchen.coffee_machine",
            brand="bosch",
            price=299.00,
            user_id=200,
            user_session="sess-u200-a",
        ),
        Row(
            event_timestamp=datetime(2019, 10, 1, 10, 10, 0),
            event_type="purchase",
            product_id=2001,
            category_id="2053013555631882699",
            category_code="appliances.kitchen.coffee_machine",
            brand="bosch",
            price=299.00,
            user_id=200,
            user_session="sess-u200-a",
        ),
    ]
    return spark.createDataFrame(rows)
