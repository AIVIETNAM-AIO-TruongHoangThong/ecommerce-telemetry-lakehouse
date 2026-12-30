"""
src/ml/feature_engineering.py
-----------------------------
Feature preparation, stratified negative downsampling, and temporal train/OOT splitting.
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
                "view_count",
                "cart_count",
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
    """Validate required columns, cast features and label to DoubleType, and impute nulls."""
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


def resolve_oot_cutoff(
    df: DataFrame,
    oot_cutoff: str | None,
    holdout_months: int = 3,
    partition_col: str = "data_partition",
) -> str | None:
    """
    Resolve the temporal OOT cutoff partition.
    Returns explicit 'YYYY-MM' as-is; when set to 'auto', holds out the latest `holdout_months`
    distinct partitions discovered from `df`.
    """
    if oot_cutoff is None:
        return None
    normalized = oot_cutoff.strip()
    if not normalized or normalized.lower() == "none":
        return None
    if normalized.lower() != "auto":
        return normalized

    if partition_col not in df.columns:
        return None
    partitions = sorted(
        str(row[partition_col])
        for row in df.select(partition_col).distinct().collect()
        if row[partition_col] is not None
    )
    if len(partitions) <= holdout_months:
        raise ValueError(
            f"Cannot hold out {holdout_months} OOT partition(s) from only {len(partitions)} total partition(s)."
        )
    return partitions[-holdout_months]


def split_temporal_train_oot(
    df: DataFrame,
    oot_cutoff_partition: str,
    partition_col: str = "data_partition",
) -> tuple[DataFrame, DataFrame]:
    """Split sessions temporally into pre-cutoff train/val (< cutoff) and OOT (>= cutoff)."""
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
    Keep 100% of positive rows (weight=1.0) and sample `negative_fraction` of negative rows
    weighted by `1 / negative_fraction` to cut training footprint on imbalanced labels.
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
