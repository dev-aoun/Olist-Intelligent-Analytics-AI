# Cell 1 — Imports and configuration
# PHASE 9 — SESSION 3: MODEL HEALTH + GOVERNANCE
# Retrospective temporal stability analysis on historical Olist data
# (2016-2018). NOT live production monitoring.
# Rebuilt to the Phase 9 plan schema. This notebook does NOT train or
# register a model. Recommendations are advisory only; retraining is
# NEVER automatic.
import json
import os
import uuid
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    BooleanType,
    TimestampType,
)

DRIFT_TABLE = "ml_data_drift_monitoring"
PERF_TABLE = "ml_performance_monitoring"
HEALTH_TABLE = "ml_model_health_monitoring"
GOVERNANCE_TABLE = "ml_model_governance"
RECOMMENDATIONS_TABLE = "ml_retraining_recommendations"
RUN_LOG_TABLE = "ml_monitoring_run_log"
MONITORING_RUN_ID = str(uuid.uuid4())
MONITORING_TIMESTAMP = datetime.now(timezone.utc).replace(tzinfo=None)

# Registered model identity (Phase 8, verified).
REGISTERED_MODEL_NAME = "Olist_Late_Delivery_Best"
MODEL_VERSION = "3"
# Phase 8 test results (verified). Review thresholds are 80 percent of
# these values: PR-AUC 0.0788, F1 0.14712.
PHASE8_TEST_PR_AUC = 0.0985
PHASE8_TEST_F1 = 0.1839
PR_AUC_REVIEW_THRESHOLD = PHASE8_TEST_PR_AUC * 0.80
F1_REVIEW_THRESHOLD = PHASE8_TEST_F1 * 0.80
ARTIFACT_PATH = (
    "/lakehouse/default/Files/phase_8_models/"
    "best_late_delivery_model.joblib"
)
METADATA_PATH = (
    "/lakehouse/default/Files/phase_8_models/"
    "best_late_delivery_model_metadata.json"
)

print("Monitoring run:", MONITORING_RUN_ID)
print("Monitoring timestamp:", MONITORING_TIMESTAMP)
print("PR-AUC review threshold:", PR_AUC_REVIEW_THRESHOLD)
print("F1 review threshold:", F1_REVIEW_THRESHOLD)


# Cell 2 — Latest monitoring runs and review triggers
# Latest run is identified by monitored_at timestamp, NOT by table order.
def latest_run_rows(table_name):
    table_pdf = spark.table(table_name).toPandas()
    if table_pdf.empty:
        raise ValueError(f"{table_name} is empty.")
    table_pdf["monitored_at"] = pd.to_datetime(table_pdf["monitored_at"])
    latest_run_id = table_pdf.sort_values(
        "monitored_at", ascending=False
    ).iloc[0]["monitoring_run_id"]
    latest_pdf = table_pdf[
        table_pdf["monitoring_run_id"] == latest_run_id
    ].copy()
    return latest_run_id, latest_pdf


drift_run_id, latest_drift = latest_run_rows(DRIFT_TABLE)
perf_run_id, latest_perf = latest_run_rows(PERF_TABLE)
health_run_id, latest_health = latest_run_rows(HEALTH_TABLE)

significant_drift_features = int(
    (latest_drift["drift_status"] == "SIGNIFICANT").sum()
)
moderate_drift_features = int(
    (latest_drift["drift_status"] == "MODERATE").sum()
)
total_drift_features = len(latest_drift)

low_perf_periods = latest_perf[
    (
        latest_perf["pr_auc"].notna()
        & (latest_perf["pr_auc"] < PR_AUC_REVIEW_THRESHOLD)
    )
    | (
        latest_perf["f1"].notna()
        & (latest_perf["f1"] < F1_REVIEW_THRESHOLD)
    )
]
low_performance_periods = len(low_perf_periods)
low_pr_months = int(
    (
        latest_perf["pr_auc"].notna()
        & (latest_perf["pr_auc"] < PR_AUC_REVIEW_THRESHOLD)
    ).sum()
)
low_f1_months = int(
    (
        latest_perf["f1"].notna()
        & (latest_perf["f1"] < F1_REVIEW_THRESHOLD)
    ).sum()
)

missing_probability_total = int(
    latest_health["missing_probability_count"].sum()
)
missing_actual_total = int(
    latest_health["missing_actual_count"].sum()
)
invalid_probability_total = int(
    latest_health["invalid_probability_count"].sum()
)

print("Latest drift run:", drift_run_id)
print(
    "Drift features:", total_drift_features,
    "| SIGNIFICANT:", significant_drift_features,
    "| MODERATE:", moderate_drift_features,
)
print("Latest performance run:", perf_run_id)
print(
    "Low-performance months:", low_performance_periods,
    f"(PR-AUC below threshold: {low_pr_months}, "
    f"F1 below threshold: {low_f1_months})",
)
print("Latest health run:", health_run_id)
print(
    "Missing probabilities:", missing_probability_total,
    "| Missing actuals:", missing_actual_total,
    "| Invalid probabilities:", invalid_probability_total,
)


# Cell 3 — Model metadata, artifact checks, governance record
# This checks the SAVED artifact/metadata files. It does not query the
# MLflow registry, so it cannot independently confirm version 3 is still
# registered there.
artifact_exists = os.path.exists(ARTIFACT_PATH)
metadata_exists = os.path.exists(METADATA_PATH)
if not metadata_exists:
    raise ValueError(
        f"Model metadata file not found: {METADATA_PATH}"
    )
with open(METADATA_PATH, "r") as metadata_file:
    metadata = json.load(metadata_file)
required_keys = [
    "model_name",
    "model_threshold",
    "feature_version",
    "feature_columns",
    "numeric_features",
    "categorical_features",
    "ml_run_id",
    "train_rows",
    "validation_rows",
    "test_rows",
]
missing_keys = [
    key for key in required_keys if key not in metadata
]
if missing_keys:
    raise ValueError(f"Metadata missing keys: {missing_keys}")

review_triggered = (
    significant_drift_features > 0
    or low_performance_periods >= 1
    or missing_probability_total > 0
    or invalid_probability_total > 0
    or missing_actual_total > 0
    or not artifact_exists
)
governance_status = "REVIEW_REQUIRED" if review_triggered else "HEALTHY"

governance_row = {
    "monitoring_run_id": MONITORING_RUN_ID,
    "recorded_at": MONITORING_TIMESTAMP,
    "model_name": REGISTERED_MODEL_NAME,
    "model_version": MODEL_VERSION,
    "model_type": str(metadata["model_name"]),
    "model_threshold": float(metadata["model_threshold"]),
    "training_ml_run_id": str(metadata["ml_run_id"]),
    "feature_version": str(metadata["feature_version"]),
    "feature_count": len(metadata["feature_columns"]),
    "numeric_feature_count": len(metadata["numeric_features"]),
    "categorical_feature_count": len(metadata["categorical_features"]),
    "train_rows": int(metadata["train_rows"]),
    "validation_rows": int(metadata["validation_rows"]),
    "test_rows": int(metadata["test_rows"]),
    "artifact_path": ARTIFACT_PATH,
    "metadata_path": METADATA_PATH,
    "artifact_exists": bool(artifact_exists),
    "metadata_exists": bool(metadata_exists),
    "monitoring_type": "RETROSPECTIVE_TEMPORAL_STABILITY",
    "governance_status": governance_status,
}

print("Model type:", governance_row["model_type"])
print("Model threshold:", governance_row["model_threshold"])
print("Training ML run id:", governance_row["training_ml_run_id"])
print("Feature count:", governance_row["feature_count"])
print("Artifact exists:", artifact_exists)
print("Metadata exists:", metadata_exists)
print("Governance status:", governance_status)


# Cell 4 — Advisory retraining recommendation (never automatic)
reasons = []
if significant_drift_features > 0:
    reasons.append(
        f"{significant_drift_features} feature(s) show SIGNIFICANT "
        "drift (PSI > 0.20); review model/data."
    )
if low_performance_periods >= 2:
    reasons.append(
        f"{low_performance_periods} months below performance review "
        "thresholds; consider retraining."
    )
elif low_performance_periods == 1:
    reasons.append(
        "1 month below performance review thresholds; "
        "monitor, no retraining yet."
    )
if missing_probability_total > 0 or invalid_probability_total > 0:
    reasons.append(
        f"Data quality: {missing_probability_total} missing and "
        f"{invalid_probability_total} invalid probabilities; "
        "review scoring data."
    )
if missing_actual_total > 0:
    reasons.append(
        f"{missing_actual_total} scored orders missing actual "
        "outcome; review label join."
    )
if not artifact_exists:
    reasons.append(
        "Model artifact file not found; verify Phase 8 artifact."
    )
if low_performance_periods >= 2:
    recommendation_status = "RETRAINING_CONSIDERATION"
elif (
    significant_drift_features > 0
    or low_performance_periods == 1
    or missing_probability_total > 0
    or invalid_probability_total > 0
    or missing_actual_total > 0
    or not artifact_exists
):
    recommendation_status = "REVIEW_RECOMMENDED"
else:
    recommendation_status = "NO_ACTION_REQUIRED"
if not reasons:
    reasons.append("No review trigger fired; continue monitoring.")

recommendation_row = {
    "monitoring_run_id": MONITORING_RUN_ID,
    "recommended_at": MONITORING_TIMESTAMP,
    "model_name": REGISTERED_MODEL_NAME,
    "model_version": MODEL_VERSION,
    "recommendation_status": recommendation_status,
    "significant_drift_features": significant_drift_features,
    "low_performance_periods": low_performance_periods,
    "missing_probability_count": missing_probability_total,
    "missing_actual_count": missing_actual_total,
    "invalid_probability_count": invalid_probability_total,
    "pr_auc_review_threshold": PR_AUC_REVIEW_THRESHOLD,
    "f1_review_threshold": F1_REVIEW_THRESHOLD,
    "automatic_retraining": False,
    "recommendation_reason": " ".join(reasons),
}

print("Recommendation:", recommendation_status)
print("Reason:", recommendation_row["recommendation_reason"])


# Cell 5 — Save outputs with explicit schemas
governance_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("recorded_at", TimestampType(), False),
    StructField("model_name", StringType(), False),
    StructField("model_version", StringType(), False),
    StructField("model_type", StringType(), False),
    StructField("model_threshold", DoubleType(), False),
    StructField("training_ml_run_id", StringType(), False),
    StructField("feature_version", StringType(), False),
    StructField("feature_count", IntegerType(), False),
    StructField("numeric_feature_count", IntegerType(), False),
    StructField("categorical_feature_count", IntegerType(), False),
    StructField("train_rows", IntegerType(), False),
    StructField("validation_rows", IntegerType(), False),
    StructField("test_rows", IntegerType(), False),
    StructField("artifact_path", StringType(), False),
    StructField("metadata_path", StringType(), False),
    StructField("artifact_exists", BooleanType(), False),
    StructField("metadata_exists", BooleanType(), False),
    StructField("monitoring_type", StringType(), False),
    StructField("governance_status", StringType(), False),
])
recommendation_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("recommended_at", TimestampType(), False),
    StructField("model_name", StringType(), False),
    StructField("model_version", StringType(), False),
    StructField("recommendation_status", StringType(), False),
    StructField("significant_drift_features", IntegerType(), False),
    StructField("low_performance_periods", IntegerType(), False),
    StructField("missing_probability_count", IntegerType(), False),
    StructField("missing_actual_count", IntegerType(), False),
    StructField("invalid_probability_count", IntegerType(), False),
    StructField("pr_auc_review_threshold", DoubleType(), False),
    StructField("f1_review_threshold", DoubleType(), False),
    StructField("automatic_retraining", BooleanType(), False),
    StructField("recommendation_reason", StringType(), False),
])
governance_spark_df = spark.createDataFrame(
    [governance_row], schema=governance_schema
)
(
    governance_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(GOVERNANCE_TABLE)
)
print("Saved:", GOVERNANCE_TABLE)
recommendation_spark_df = spark.createDataFrame(
    [recommendation_row], schema=recommendation_schema
)
(
    recommendation_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(RECOMMENDATIONS_TABLE)
)
print("Saved:", RECOMMENDATIONS_TABLE)


# Cell 6 — Append monitoring run log
run_log_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("rows_written", IntegerType(), False),
    StructField("details", StringType(), True),
])
run_log_row = [(
    MONITORING_RUN_ID,
    "NB_Olist_ML_Model_Governance",
    MONITORING_TIMESTAMP,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    2,
    "1 governance + 1 recommendation record.",
)]
run_log_df = spark.createDataFrame(
    run_log_row,
    schema=run_log_schema,
)
(
    run_log_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(RUN_LOG_TABLE)
)
print("Monitoring run logged.")


# Cell 7 — Verification
# NOTE: load each table ONCE and filter on that same DataFrame object.
saved_gov_df = spark.table(GOVERNANCE_TABLE)
saved_gov_df = saved_gov_df.filter(
    saved_gov_df["monitoring_run_id"] == MONITORING_RUN_ID
)
saved_rec_df = spark.table(RECOMMENDATIONS_TABLE)
saved_rec_df = saved_rec_df.filter(
    saved_rec_df["monitoring_run_id"] == MONITORING_RUN_ID
)
if saved_gov_df.count() != 1:
    raise AssertionError(
        f"Expected 1 governance record; found {saved_gov_df.count()}."
    )
if saved_rec_df.count() != 1:
    raise AssertionError(
        "Expected 1 recommendation record; "
        f"found {saved_rec_df.count()}."
    )
gov_pdf = saved_gov_df.toPandas()
rec_pdf = saved_rec_df.toPandas()
if str(gov_pdf.iloc[0]["model_version"]) != MODEL_VERSION:
    raise AssertionError(
        f"Expected model_version {MODEL_VERSION}; "
        f"found {gov_pdf.iloc[0]['model_version']}."
    )
if rec_pdf.iloc[0]["automatic_retraining"]:
    raise AssertionError("automatic_retraining must be False.")
print("Governance status:", gov_pdf.iloc[0]["governance_status"])
print("Recommendation:", rec_pdf.iloc[0]["recommendation_status"])
print("PASS: governance and retraining recommendation saved and verified.")
