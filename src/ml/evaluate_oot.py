"""
src/ml/evaluate_oot.py
----------------------
Out-of-Time (OOT) Batch Inference, Temporal Validation & Concept Drift Engine:
1. Loads persisted PipelineModel from MinIO S3A (or local path).
2. Runs distributed batch inference on OOT partitions (>= oot_cutoff_partition).
3. Computes ROC-AUC, PR-AUC, Feature Importances, and Monthly Conversion Drift.
4. Writes session predictions to Iceberg `lakehouse.gold_session_predictions`.
5. Writes evaluation metrics to Iceberg `lakehouse.gold_ml_metrics` and JSON report.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import load_lakehouse_config, load_ml_config
from src.common.logger import get_logger
from src.common.spark_session import get_spark_session
from src.ml.feature_engineering import (
    get_feature_columns,
    prepare_ml_dataframe,
    split_temporal_train_oot,
)

logger = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Out-of-Time ML Evaluation & Iceberg Scoring")
    parser.add_argument("--model-path", type=str, default=None, help="Persisted PipelineModel URI.")
    parser.add_argument("--input-table", type=str, default=None, help="Gold Iceberg feature table.")
    parser.add_argument("--test-input", type=str, default=None, help="Optional Parquet test input.")
    parser.add_argument(
        "--predictions-table",
        type=str,
        default=None,
        help="Target Iceberg predictions table (default: lakehouse.gold_session_predictions).",
    )
    parser.add_argument(
        "--metrics-table",
        type=str,
        default=None,
        help="Target Iceberg metrics table (default: lakehouse.gold_ml_metrics).",
    )
    parser.add_argument(
        "--metrics-output",
        type=str,
        default=None,
        help="Local JSON path for OOT evaluation report.",
    )
    parser.add_argument(
        "--oot-cutoff",
        type=str,
        default=None,
        help="Temporal YYYY-MM cutoff for OOT partitions.",
    )
    parser.add_argument(
        "--model-version",
        type=str,
        default="gbt-v2-leakfree",
        help="Version tag attached to predictions and metrics.",
    )
    return parser.parse_args(argv)


def evaluate(predictions_df: DataFrame, label_col: str = "is_purchased") -> dict[str, float]:
    """Compute ROC-AUC and PR-AUC on scored predictions DataFrame."""
    roc_evaluator = BinaryClassificationEvaluator(
        labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    pr_evaluator = BinaryClassificationEvaluator(
        labelCol=label_col, rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    total_sessions = predictions_df.count()
    positive_rate = (
        predictions_df.agg(F.avg(F.col(label_col).cast("double")).alias("rate")).collect()[0][
            "rate"
        ]
        or 0.0
    )
    return {
        "roc_auc": float(roc_evaluator.evaluate(predictions_df)),
        "pr_auc": float(pr_evaluator.evaluate(predictions_df)),
        "oot_session_count": int(total_sessions),
        "oot_actual_conversion_rate": float(positive_rate),
    }


def extract_feature_importance(
    model: PipelineModel, feature_cols: list[str]
) -> list[tuple[str, float]]:
    """Extract and rank feature importances descending from the fitted GBT stage."""
    gbt_model = model.stages[-1]
    importances = gbt_model.featureImportances.toArray().tolist()
    ranked = sorted(
        (
            (col_name, float(score))
            for col_name, score in zip(feature_cols, importances, strict=False)
        ),
        key=lambda item: item[1],
        reverse=True,
    )
    return ranked


def build_predictions_output(predictions_df: DataFrame, model_version: str = "gbt-v1") -> DataFrame:
    """Format Iceberg-ready predictions table with scalar conversion_probability."""
    prob_array = vector_to_array(F.col("probability"))
    select_cols = [
        F.col("computed_session_id"),
        F.col("user_id"),
        F.col("data_partition")
        if "data_partition" in predictions_df.columns
        else F.lit("unknown").alias("data_partition"),
        prob_array.getItem(1).cast("double").alias("conversion_probability"),
        (F.col("prediction") >= 1.0).alias("predicted_purchase"),
        (F.col("is_purchased") >= 1.0).alias("actual_is_purchased"),
        F.lit(model_version).alias("model_version"),
        F.current_timestamp().alias("scored_at"),
    ]
    return predictions_df.select(*select_cols)


def compute_monthly_drift(scored_df: DataFrame) -> list[dict[str, float | str | int]]:
    """Track conversion rate & predicted probability shift per OOT month."""
    if "data_partition" not in scored_df.columns:
        return []
    rows = (
        scored_df.groupBy("data_partition")
        .agg(
            F.count("*").alias("sessions"),
            F.avg("conversion_probability").alias("avg_pred_prob"),
            F.avg(F.col("actual_is_purchased").cast("double")).alias("actual_rate"),
        )
        .orderBy("data_partition")
        .collect()
    )
    return [
        {
            "data_partition": str(r["data_partition"]),
            "sessions": int(r["sessions"]),
            "avg_predicted_prob": float(r["avg_pred_prob"] or 0.0),
            "actual_conversion_rate": float(r["actual_rate"] or 0.0),
            "calibration_gap": float((r["avg_pred_prob"] or 0.0) - (r["actual_rate"] or 0.0)),
        }
        for r in rows
    ]


def write_metrics_json(
    metrics: dict,
    feature_importance: list[tuple[str, float]],
    monthly_drift: list[dict],
    output_path: str,
    model_version: str = "gbt-v1",
) -> dict:
    report = {
        "evaluated_at": datetime.now(UTC).isoformat(),
        "model_version": model_version,
        "metrics": metrics,
        "feature_importance": [
            {"feature": name, "importance": score} for name, score in feature_importance
        ],
        "monthly_drift": monthly_drift,
    }
    parent = os.path.dirname(output_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    logger.info(f"Exported OOT evaluation report to {output_path}")
    return report


def _qualify(table_name: str, catalog_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) == 3:
        return table_name
    if len(parts) == 2:
        return f"{catalog_name}.{table_name}"
    return f"{catalog_name}.lakehouse.{table_name}"


def write_predictions_to_iceberg(
    spark: SparkSession,
    scored_df: DataFrame,
    predictions_table: str,
    catalog_name: str = "lakehouse",
) -> None:
    qualified = _qualify(predictions_table, catalog_name)
    namespace = ".".join(qualified.split(".")[:-1])
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    if not spark.catalog.tableExists(qualified):
        (
            scored_df.limit(0)
            .writeTo(qualified)
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .partitionedBy("data_partition")
            .create()
        )

    logger.info(f"Committing scored predictions idempotently to {qualified}")
    scored_df.writeTo(qualified).overwritePartitions()


def write_metrics_to_iceberg(
    spark: SparkSession,
    metrics: dict,
    model_version: str,
    metrics_table: str,
    catalog_name: str = "lakehouse",
) -> None:
    qualified = _qualify(metrics_table, catalog_name)
    namespace = ".".join(qualified.split(".")[:-1])
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    row_df = spark.createDataFrame(
        [
            (
                model_version,
                float(metrics["roc_auc"]),
                float(metrics["pr_auc"]),
                int(metrics["oot_session_count"]),
                float(metrics["oot_actual_conversion_rate"]),
                datetime.now(UTC).isoformat(),
            )
        ],
        [
            "model_version",
            "roc_auc",
            "pr_auc",
            "oot_session_count",
            "oot_actual_conversion_rate",
            "evaluated_at_utc",
        ],
    )
    if not spark.catalog.tableExists(qualified):
        (
            row_df.limit(0)
            .writeTo(qualified)
            .tableProperty("format-version", "2")
            .tableProperty("write.parquet.compression-codec", "zstd")
            .create()
        )
    row_df.writeTo(qualified).append()
    logger.info(f"Recorded OOT evaluation metrics in Iceberg table {qualified}")


def main() -> None:
    args = parse_args()
    lh_cfg = load_lakehouse_config()
    ml_cfg = load_ml_config()

    catalog_name = lh_cfg.get("catalog", {}).get("name", "lakehouse")
    tables = lh_cfg.get("tables", {})
    feature_cols = get_feature_columns()
    label_col = ml_cfg.get("label_column", "is_purchased")
    oot_cutoff = args.oot_cutoff or ml_cfg.get("oot_cutoff_partition", "2020-02")

    model_path = args.model_path or ml_cfg.get(
        "model_output", "s3a://ecommerce-lakehouse/models/gbt_conversion/latest"
    )
    input_table = args.input_table or tables.get("mart_ml_features", "lakehouse.mart_ml_features")
    predictions_table = args.predictions_table or ml_cfg.get(
        "predictions_table", "lakehouse.gold_session_predictions"
    )
    metrics_table = args.metrics_table or ml_cfg.get("metrics_table", "lakehouse.gold_ml_metrics")
    metrics_output = args.metrics_output or ml_cfg.get(
        "metrics_output", "data/metrics/oot_evaluation.json"
    )

    spark = get_spark_session(app_name="ecommerce-ml-oot-evaluation")
    try:
        if args.test_input:
            raw_df = spark.read.parquet(args.test_input)
        else:
            raw_df = spark.table(_qualify(input_table, catalog_name))

        prepared_df = prepare_ml_dataframe(raw_df, feature_cols=feature_cols, label_col=label_col)
        if oot_cutoff and "data_partition" in prepared_df.columns:
            _, oot_df = split_temporal_train_oot(prepared_df, oot_cutoff_partition=oot_cutoff)
        else:
            oot_df = prepared_df

        logger.info(f"Loading PipelineModel from {model_path}")
        model = PipelineModel.load(model_path)

        predictions_df = model.transform(oot_df)
        metrics = evaluate(predictions_df, label_col=label_col)
        feature_importance = extract_feature_importance(model, feature_cols)

        scored_df = build_predictions_output(predictions_df, model_version=args.model_version)
        monthly_drift = compute_monthly_drift(scored_df)

        if not args.test_input:
            write_predictions_to_iceberg(spark, scored_df, predictions_table, catalog_name)
            write_metrics_to_iceberg(
                spark, metrics, args.model_version, metrics_table, catalog_name
            )

        write_metrics_json(
            metrics=metrics,
            feature_importance=feature_importance,
            monthly_drift=monthly_drift,
            output_path=metrics_output,
            model_version=args.model_version,
        )
        logger.info(f"OOT evaluation finished. Metrics: {metrics}")
    finally:
        spark.stop()
        logger.info("SparkSession stopped cleanly.")


if __name__ == "__main__":
    main()
