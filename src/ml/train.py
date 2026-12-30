"""
src/ml/train.py
---------------
Distributed Spark MLlib Conversion Prediction Training Engine:
1. Loads Gold feature store from Apache Iceberg (lakehouse.mart_ml_features) or Parquet path.
2. Applies temporal cutoff (< oot_cutoff_partition) to prevent future leakage.
3. Applies stratified negative downsampling with inverse-probability sample weights.
4. Fits scale-invariant Spark ML Pipeline: VectorAssembler -> GBTClassifier (no StandardScaler overhead).
5. Evaluates validation ROC-AUC & PR-AUC on unweighted validation split.
6. Persists PipelineModel to MinIO S3A (or local path) + optional MLflow tracking.
"""

from __future__ import annotations

import argparse
import os
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import load_lakehouse_config, load_ml_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session
from src.ml.feature_engineering import (
    get_feature_columns,
    prepare_ml_dataframe,
    split_temporal_train_oot,
    stratified_downsample_with_weights,
)

logger = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark MLlib GBT Conversion Training")
    parser.add_argument(
        "--input-table",
        type=str,
        default=None,
        help="Gold Iceberg feature store table (default from lakehouse_config.yaml).",
    )
    parser.add_argument(
        "--input-path",
        type=str,
        default=None,
        help="Optional Parquet path override (useful for local/offline runs).",
    )
    parser.add_argument(
        "--model-output",
        type=str,
        default=None,
        help="Target path to persist fitted PipelineModel (MinIO S3A or local).",
    )
    parser.add_argument(
        "--oot-cutoff",
        type=str,
        default=None,
        help="Temporal YYYY-MM cutoff separating training vs OOT test.",
    )
    parser.add_argument(
        "--val-ratio",
        type=float,
        default=None,
        help="Validation split ratio within pre-OOT training data.",
    )
    parser.add_argument(
        "--negative-fraction",
        type=float,
        default=None,
        help="Stratified negative class sampling fraction in (0, 1] (default from ml_config.yaml).",
    )
    return parser.parse_args(argv)


def build_pipeline(
    feature_cols: list[str] | None = None,
    label_col: str = "is_purchased",
    weight_col: str | None = "sample_weight",
    max_iter: int = 20,
    max_depth: int = 5,
    max_bins: int = 32,
    subsampling_rate: float = 0.8,
    checkpoint_interval: int = 10,
    seed: int = 42,
) -> Pipeline:
    """
    Construct memory-efficient Spark ML Pipeline: VectorAssembler -> GBTClassifier.
    Tree models are scale-invariant, so omitting StandardScaler eliminates an extra
    full dataset pass and cuts executor memory pressure.
    """
    cols = feature_cols or get_feature_columns()

    assembler = VectorAssembler(
        inputCols=cols,
        outputCol="features",
        handleInvalid="keep",
    )
    gbt_kwargs: dict = {
        "featuresCol": "features",
        "labelCol": label_col,
        "maxIter": max_iter,
        "maxDepth": max_depth,
        "maxBins": max_bins,
        "subsamplingRate": subsampling_rate,
        "checkpointInterval": checkpoint_interval,
        "cacheNodeIds": False,
        "seed": seed,
    }
    if weight_col:
        gbt_kwargs["weightCol"] = weight_col

    gbt = GBTClassifier(**gbt_kwargs)
    return Pipeline(stages=[assembler, gbt])


def split_data(
    df: DataFrame, val_ratio: float = 0.2, seed: int = 42
) -> tuple[DataFrame, DataFrame]:
    """Perform reproducible random train/validation split."""
    train_ratio = max(0.01, min(0.99, 1.0 - val_ratio))
    train_df, val_df = df.randomSplit([train_ratio, 1.0 - train_ratio], seed=seed)
    return train_df, val_df


def evaluate_validation(
    predictions_df: DataFrame, label_col: str = "is_purchased"
) -> dict[str, float]:
    roc_eval = BinaryClassificationEvaluator(
        labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    pr_eval = BinaryClassificationEvaluator(
        labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    return {
        "val_roc_auc": float(roc_eval.evaluate(predictions_df)),
        "val_pr_auc": float(pr_eval.evaluate(predictions_df)),
    }


def _log_to_mlflow_if_configured(params: dict, metrics: dict, model_uri: str) -> None:
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", "").strip()
    if not tracking_uri:
        return
    try:
        import mlflow

        mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment("ecommerce-conversion-gbt")
        with mlflow.start_run(run_name=f"gbt-{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}"):
            mlflow.log_params(params)
            mlflow.log_metrics(metrics)
            mlflow.set_tag("model_artifact_uri", model_uri)
        logger.info(f"Logged training run to MLflow at {tracking_uri}")
    except Exception as exc:
        logger.warning(f"MLflow logging skipped due to error: {exc}")


def train_model(
    spark: SparkSession,
    df: DataFrame,
    model_output: str,
    feature_cols: list[str] | None = None,
    label_col: str = "is_purchased",
    weight_col: str = "sample_weight",
    oot_cutoff: str | None = "2020-02",
    val_ratio: float = 0.2,
    negative_sample_fraction: float = 0.15,
    max_iter: int = 20,
    max_depth: int = 5,
    max_bins: int = 32,
    subsampling_rate: float = 0.8,
    checkpoint_interval: int = 10,
    seed: int = 42,
) -> tuple[PipelineModel, dict[str, float]]:
    cols = feature_cols or get_feature_columns()
    prepared_df = prepare_ml_dataframe(df, feature_cols=cols, label_col=label_col)

    if oot_cutoff and "data_partition" in prepared_df.columns:
        train_pool_df, _ = split_temporal_train_oot(prepared_df, oot_cutoff_partition=oot_cutoff)
    else:
        train_pool_df = prepared_df

    # Single-pass deterministic hash split + training negative downsampling materialized
    # into MEMORY_AND_DISK. Eliminates randomSplit's full-partition Sort and decouples
    # iterative GBT stages + validation from Iceberg S3FileIO connection pool lifecycles.
    bounded_val_ratio = max(0.01, min(0.99, val_ratio))
    bounded_neg_frac = max(0.001, min(1.0, negative_sample_fraction))
    neg_weight = 1.0 / bounded_neg_frac

    if "computed_session_id" in train_pool_df.columns:
        val_threshold = int(round(bounded_val_ratio * 10_000))
        is_val_expr = (
            F.pmod(
                F.abs(F.xxhash64(F.col("computed_session_id"), F.lit(seed))),
                F.lit(10_000),
            )
            < F.lit(val_threshold)
        )
        selected_cols = [*cols, label_col]
        pool_with_flags = train_pool_df.withColumn("_is_val", is_val_expr).filter(
            F.col("_is_val")
            | (F.col(label_col) >= 1.0)
            | (F.rand(seed) < F.lit(bounded_neg_frac))
        )
        if weight_col:
            pool_with_flags = pool_with_flags.withColumn(
                weight_col,
                F.when(F.col("_is_val") | (F.col(label_col) >= 1.0), F.lit(1.0)).otherwise(
                    F.lit(neg_weight)
                ),
            )
            selected_cols.append(weight_col)
        materialized_pool = pool_with_flags.select(*selected_cols, "_is_val").persist(
            StorageLevel.MEMORY_AND_DISK
        )
        train_df = materialized_pool.filter(~F.col("_is_val")).drop("_is_val")
        val_df = materialized_pool.filter(F.col("_is_val")).drop("_is_val")
    else:
        raw_train_df, raw_val_df = split_data(train_pool_df, val_ratio=bounded_val_ratio, seed=seed)
        train_df = stratified_downsample_with_weights(
            raw_train_df,
            label_col=label_col,
            negative_fraction=bounded_neg_frac,
            seed=seed,
            weight_col=weight_col or "sample_weight",
        ).persist(StorageLevel.MEMORY_AND_DISK)
        val_df = raw_val_df.persist(StorageLevel.DISK_ONLY)
        materialized_pool = None

    if checkpoint_interval > 0:
        checkpoint_dir = (
            f"{model_output.rstrip('/')}_checkpoints"
            if model_output.startswith("s3a://")
            else "/tmp/spark-ml-checkpoints"
        )
        spark.sparkContext.setCheckpointDir(checkpoint_dir)

    pipeline = build_pipeline(
        feature_cols=cols,
        label_col=label_col,
        weight_col=weight_col,
        max_iter=max_iter,
        max_depth=max_depth,
        max_bins=max_bins,
        subsampling_rate=subsampling_rate,
        checkpoint_interval=checkpoint_interval,
        seed=seed,
    )

    try:
        if materialized_pool is not None:
            cached_rows = materialized_pool.count()
            logger.info(
                f"Materialized single-pass train+val pool ({cached_rows:,} rows) into MEMORY_AND_DISK."
            )
        else:
            cached_rows = train_df.count()
            logger.info(f"Materialized downsampled train split ({cached_rows:,} rows).")

        logger.info(
            f"Fitting GBTClassifier pipeline (max_iter={max_iter}, max_depth={max_depth}, "
            f"max_bins={max_bins}, neg_sample_frac={negative_sample_fraction}, features={len(cols)})..."
        )
        fitted_model = pipeline.fit(train_df)

        val_predictions = fitted_model.transform(val_df)
        metrics = evaluate_validation(val_predictions, label_col=label_col)
        logger.info(f"Validation metrics: {metrics}")
    finally:
        if materialized_pool is not None:
            materialized_pool.unpersist()
        else:
            train_df.unpersist()
            val_df.unpersist()

    logger.info(f"Saving PipelineModel to {model_output}")
    fitted_model.write().overwrite().save(model_output)

    _log_to_mlflow_if_configured(
        params={
            "max_iter": max_iter,
            "max_depth": max_depth,
            "max_bins": max_bins,
            "subsampling_rate": subsampling_rate,
            "negative_sample_fraction": negative_sample_fraction,
            "val_ratio": val_ratio,
            "oot_cutoff": oot_cutoff or "none",
            "num_features": len(cols),
        },
        metrics=metrics,
        model_uri=model_output,
    )
    return fitted_model, metrics


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


def main() -> None:
    args = parse_args()
    lh_cfg = load_lakehouse_config()
    ml_cfg = load_ml_config()

    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")
    default_table = lh_cfg.get("tables", {}).get("mart_ml_features", "lakehouse.mart_ml_features")
    input_table = args.input_table or default_table
    model_output = args.model_output or ml_cfg.get(
        "model_output", "s3a://ecommerce-lakehouse/models/gbt_conversion/latest"
    )
    oot_cutoff = args.oot_cutoff or ml_cfg.get("oot_cutoff_partition", "2020-02")
    val_ratio = (
        args.val_ratio if args.val_ratio is not None else float(ml_cfg.get("val_ratio", 0.2))
    )
    neg_frac = (
        args.negative_fraction
        if args.negative_fraction is not None
        else float(ml_cfg.get("negative_sample_fraction", 0.15))
    )
    gbt_cfg = ml_cfg.get("gbt", {})
    max_iter = int(gbt_cfg.get("max_iter", 20))
    max_depth = int(gbt_cfg.get("max_depth", 5))
    max_bins = int(gbt_cfg.get("max_bins", 32))
    subsampling_rate = float(gbt_cfg.get("subsampling_rate", 0.8))
    checkpoint_interval = int(gbt_cfg.get("checkpoint_interval", 10))
    seed = int(ml_cfg.get("random_seed", 42))
    label_col = ml_cfg.get("label_column", "is_purchased")
    weight_col = ml_cfg.get("weight_column", "sample_weight")

    spark = get_spark_session(app_name="ecommerce-ml-training")
    try:
        if args.input_path:
            logger.info(f"Loading training features from Parquet path: {args.input_path}")
            df = spark.read.parquet(args.input_path)
        else:
            qualified = _qualify(input_table, catalog_name)
            logger.info(f"Loading training features from Iceberg table: {qualified}")
            df = spark.table(qualified)

        train_model(
            spark=spark,
            df=df,
            model_output=model_output,
            label_col=label_col,
            weight_col=weight_col,
            oot_cutoff=oot_cutoff,
            val_ratio=val_ratio,
            negative_sample_fraction=neg_frac,
            max_iter=max_iter,
            max_depth=max_depth,
            max_bins=max_bins,
            subsampling_rate=subsampling_rate,
            checkpoint_interval=checkpoint_interval,
            seed=seed,
        )
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
