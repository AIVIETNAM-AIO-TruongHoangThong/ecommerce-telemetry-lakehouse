"""
src/ml/feature_engineering.py
-----------------------------
Shared ML feature validation, null-imputation, stratified negative downsampling,
and temporal train/OOT split utilities for the E-Commerce Conversion Prediction Engine.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src.common.config import load_ml_config


def get_feature_columns() -> list[str]:
    ml_cfg = load_ml_config()
    return list(
        ml_cfg.get(
            "feature_columns",
            [
                "session_duration_sec",
                "hour_of_day_start",
                "day_of_week_start",
                "total_events",
                "view_count",
                "cart_count",
                "remove_count",
                "distinct_products",
                "distinct_categories",
                "avg_price_viewed",
                "max_price_viewed",
            ],
        )
    )


def prepare_ml_dataframe(
    df: DataFrame,
    feature_cols: list[str] | None = None,
    label_col: str = "is_purchased",
) -> DataFrame:
    """
    Validate required ML columns, cast features & label to DoubleType, and fill nulls safely.
    """
    cols = feature_cols or get_feature_columns()
    missing = set(cols) - set(df.columns)
    if missing:
        raise ValueError(f"Missing required ML feature columns: {sorted(missing)}")

    prepared = df
    for col_name in cols:
        prepared = prepared.withColumn(
            col_name, F.coalesce(F.col(col_name).cast(DoubleType()), F.lit(0.0))
        )

    if label_col in prepared.columns:
        prepared = prepared.withColumn(
            label_col, F.coalesce(F.col(label_col).cast(DoubleType()), F.lit(0.0))
        )

    return prepared


def split_temporal_train_oot(
    df: DataFrame,
    oot_cutoff_partition: str = "2020-02",
    partition_col: str = "data_partition",
) -> tuple[DataFrame, DataFrame]:
    """
    Split Gold session feature store temporally to prevent future leakage:
    - Train/Val window: data_partition < oot_cutoff_partition (e.g. 2019-10 .. 2020-01)
    - Out-of-Time (OOT) test window: data_partition >= oot_cutoff_partition (e.g. 2020-02 .. 2020-04)
    """
    if partition_col not in df.columns:
        raise ValueError(f"Partition column '{partition_col}' not found for temporal split.")

    train_window_df = df.filter(F.col(partition_col) < F.lit(oot_cutoff_partition))
    oot_window_df = df.filter(F.col(partition_col) >= F.lit(oot_cutoff_partition))
    return train_window_df, oot_window_df


def stratified_downsample_with_weights(
    df: DataFrame,
    label_col: str = "is_purchased",
    negative_fraction: float = 0.15,
    seed: int = 42,
    weight_col: str = "sample_weight",
) -> DataFrame:
    """
    Keep 100% of positive (purchase) sessions and downsample majority negative sessions
    with inverse-probability weights so tree models remain calibrated while significantly
    reducing training memory and compute overhead on imbalanced clickstream data.
    """
    if negative_fraction >= 1.0:
        return df.withColumn(weight_col, F.lit(1.0))

    if negative_fraction <= 0.0:
        raise ValueError("negative_fraction must be in (0.0, 1.0].")

    positives = df.filter(F.col(label_col) >= 1.0).withColumn(weight_col, F.lit(1.0))
    negatives = (
        df.filter(F.col(label_col) < 1.0)
        .sample(withReplacement=False, fraction=negative_fraction, seed=seed)
        .withColumn(weight_col, F.lit(1.0 / negative_fraction))
    )
    return positives.unionByName(negatives)
