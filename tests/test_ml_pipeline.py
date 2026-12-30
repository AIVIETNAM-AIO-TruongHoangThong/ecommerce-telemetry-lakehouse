"""
tests/test_ml_pipeline.py
-------------------------
End-to-end unit tests for Spark MLlib Conversion Prediction Engine
(Temporal split, Stratified Negative Downsampling + Weights, GBT Train, OOT Eval, Drift).
"""

import json

from pyspark.ml import PipelineModel
from pyspark.sql import Row

from src.ml.evaluate_oot import (
    build_predictions_output,
    compute_monthly_drift,
    evaluate,
    extract_feature_importance,
    write_metrics_json,
)
from src.ml.feature_engineering import (
    get_feature_columns,
    prepare_ml_dataframe,
    resolve_oot_cutoff,
    split_temporal_train_oot,
    stratified_downsample_with_weights,
)
from src.ml.train import train_model


def _build_synthetic_gold_features(spark):
    """Build deterministic Gold feature rows spanning train (2019-10..2020-01) and OOT (2020-02..2020-03)."""
    rows = []
    partitions = ["2019-10", "2019-11", "2019-12", "2020-01", "2020-02", "2020-03"]
    idx = 0
    for part in partitions:
        for i in range(12):
            idx += 1
            purchased = i % 2 == 0
            rows.append(
                Row(
                    computed_session_id=f"u{idx}_1",
                    user_id=idx,
                    session_duration_sec=600.0 if purchased else 45.0,
                    hour_of_day_start=14 if purchased else 3,
                    day_of_week_start=5 if purchased else 2,
                    total_events=8 if purchased else 2,
                    view_count=4 if purchased else 2,
                    cart_count=3 if purchased else 0,
                    remove_count=0,
                    distinct_products=3 if purchased else 1,
                    distinct_categories=2 if purchased else 1,
                    avg_price_viewed=250.0 if purchased else 50.0,
                    max_price_viewed=320.0 if purchased else 60.0,
                    is_purchased=purchased,
                    data_partition=part,
                )
            )
    return spark.createDataFrame(rows)


def test_feature_columns_exclude_target_leakage():
    cols = set(get_feature_columns())
    assert "total_events" not in cols
    assert "purchase_count" not in cols
    assert "is_purchased" not in cols
    assert {"view_count", "cart_count", "session_duration_sec"} <= cols


def test_temporal_split_prevents_leakage(spark):
    df = _build_synthetic_gold_features(spark)
    auto_cutoff = resolve_oot_cutoff(df, oot_cutoff="auto", holdout_months=2)
    assert auto_cutoff == "2020-02"

    train_df, oot_df = split_temporal_train_oot(df, oot_cutoff_partition=auto_cutoff)

    train_parts = {
        r["data_partition"] for r in train_df.select("data_partition").distinct().collect()
    }
    oot_parts = {r["data_partition"] for r in oot_df.select("data_partition").distinct().collect()}

    assert train_parts == {"2019-10", "2019-11", "2019-12", "2020-01"}
    assert oot_parts == {"2020-02", "2020-03"}


def test_stratified_downsampling_preserves_all_positives_and_weights(spark):
    df = prepare_ml_dataframe(_build_synthetic_gold_features(spark))
    downsampled = stratified_downsample_with_weights(
        df, label_col="is_purchased", negative_fraction=0.25, seed=42
    )

    pos_rows = downsampled.filter("is_purchased >= 1.0").collect()
    neg_rows = downsampled.filter("is_purchased < 1.0").collect()

    # All 36 positive rows preserved with weight 1.0
    assert len(pos_rows) == 36
    assert all(r["sample_weight"] == 1.0 for r in pos_rows)

    # Negatives downsampled with inverse-probability weight = 1 / 0.25 = 4.0
    assert len(neg_rows) < 36
    assert all(r["sample_weight"] == 4.0 for r in neg_rows)


def test_train_save_load_and_oot_evaluate(spark, tmp_path):
    gold_df = _build_synthetic_gold_features(spark)
    feature_cols = get_feature_columns()
    model_dir = str(tmp_path / "gbt_model")
    metrics_file = str(tmp_path / "oot_metrics.json")

    fitted_model, val_metrics = train_model(
        spark=spark,
        df=gold_df,
        model_output=model_dir,
        feature_cols=feature_cols,
        oot_cutoff="2020-02",
        val_ratio=0.25,
        negative_sample_fraction=0.5,
        max_iter=5,
        max_depth=3,
        max_bins=16,
        checkpoint_interval=10,
        seed=42,
    )

    assert fitted_model is not None
    # Verify 2-stage pipeline (VectorAssembler -> GBTClassifier, no StandardScaler overhead)
    assert len(fitted_model.stages) == 2
    assert 0.5 <= val_metrics["val_roc_auc"] <= 1.0

    # Reload persisted model and evaluate on OOT partitions
    reloaded = PipelineModel.load(model_dir)
    prepared = prepare_ml_dataframe(gold_df, feature_cols=feature_cols)
    _, oot_df = split_temporal_train_oot(prepared, oot_cutoff_partition="2020-02")

    predictions = reloaded.transform(oot_df)
    oot_metrics = evaluate(predictions)
    importances = extract_feature_importance(reloaded, feature_cols)
    scored_output = build_predictions_output(predictions, model_version="gbt-test")
    drift = compute_monthly_drift(scored_output)
    report = write_metrics_json(
        oot_metrics, importances, drift, metrics_file, model_version="gbt-test"
    )

    assert oot_metrics["roc_auc"] >= 0.8
    assert oot_metrics["oot_session_count"] == 24
    assert len(importances) == len(feature_cols)
    assert len(drift) == 2
    assert set(scored_output.columns) >= {
        "computed_session_id",
        "conversion_probability",
        "predicted_purchase",
        "actual_is_purchased",
        "model_version",
    }

    with open(metrics_file, encoding="utf-8") as fh:
        loaded_json = json.load(fh)
    assert loaded_json["model_version"] == "gbt-test"
    assert loaded_json["metrics"]["roc_auc"] == report["metrics"]["roc_auc"]
