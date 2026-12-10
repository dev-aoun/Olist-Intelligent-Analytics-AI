# Cell 1 — Imports and configuration
# PHASE 9 — SESSION 2: PERFORMANCE + HEALTH MONITORING
# Retrospective temporal stability analysis on historical Olist data
# (2016-2018). NOT live production monitoring.
# Rebuilt to the Phase 9 plan schema: monthly performance from
# ml_late_delivery_scores joined to the authoritative actual target
# (late_delivery_flag) in analytics_ml_features.
import uuid
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    TimestampType,
)
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)

SCORES_TABLE = "ml_late_delivery_scores"
FEATURES_TABLE = "analytics_ml_features"
PERF_TABLE = "ml_performance_monitoring"
HEALTH_TABLE = "ml_model_health_monitoring"
RUN_LOG_TABLE = "ml_monitoring_run_log"
MONITORING_RUN_ID = str(uuid.uuid4())
MONITORING_TIMESTAMP = datetime.now(timezone.utc).replace(tzinfo=None)

print("Monitoring run:", MONITORING_RUN_ID)
print("Monitoring timestamp:", MONITORING_TIMESTAMP)


# Cell 2 — Load scores, join authoritative actual, build monthly periods
scores_df = spark.table(SCORES_TABLE)
required_score_columns = [
    "order_id",
    "purchase_timestamp",
    "late_delivery_probability",
    "predicted_label",
    "risk_category",
    "model_name",
    "threshold_used",
    "ml_run_id",
]
missing_columns = [
    column_name
    for column_name in required_score_columns
    if column_name not in scores_df.columns
]
if missing_columns:
    raise ValueError(
        f"Missing required scores-table columns: {missing_columns}"
    )
features_df = spark.table(FEATURES_TABLE)
if "late_delivery_flag" not in features_df.columns:
    raise ValueError("Missing late_delivery_flag in feature table.")

scores_pdf = scores_df.select(*required_score_columns).toPandas()
features_pdf = features_df.select(
    "order_id", "late_delivery_flag"
).toPandas()
if scores_pdf.empty:
    raise ValueError("Scores table is empty.")
if scores_pdf["order_id"].duplicated().any():
    raise ValueError("Scores table must contain one row per order_id.")
if features_pdf["order_id"].duplicated().any():
    raise ValueError("Feature table must contain one row per order_id.")

# Model identity must be single-valued across the scores table.
model_names = scores_pdf["model_name"].dropna().unique()
thresholds = scores_pdf["threshold_used"].dropna().unique()
ml_run_ids = scores_pdf["ml_run_id"].dropna().unique()
if len(model_names) != 1 or len(thresholds) != 1 or len(ml_run_ids) != 1:
    raise ValueError(
        "Expected one model/threshold/ml_run_id, found "
        f"models={list(model_names)}, thresholds={list(thresholds)}, "
        f"ml_run_ids={list(ml_run_ids)}."
    )
MODEL_NAME = str(model_names[0])
THRESHOLD_USED = float(thresholds[0])
ML_RUN_ID = str(ml_run_ids[0])

merged_pdf = scores_pdf.merge(
    features_pdf, on="order_id", how="left", validate="one_to_one",
)
if len(merged_pdf) != len(scores_pdf):
    raise ValueError(
        "Join changed row count; expected one-to-one on order_id."
    )
merged_pdf["purchase_timestamp"] = pd.to_datetime(
    merged_pdf["purchase_timestamp"], errors="coerce"
)
dropped_no_timestamp = int(merged_pdf["purchase_timestamp"].isna().sum())
merged_pdf = merged_pdf.dropna(subset=["purchase_timestamp"])
merged_pdf["monitoring_period"] = merged_pdf["purchase_timestamp"].dt.strftime(
    "%Y-%m"
)
# Authoritative actual target comes from the feature table, not from the
# scores table's own actual_late column.
merged_pdf["actual"] = pd.to_numeric(
    merged_pdf["late_delivery_flag"], errors="coerce"
)
merged_pdf["probability"] = pd.to_numeric(
    merged_pdf["late_delivery_probability"], errors="coerce"
)
merged_pdf["predicted_label"] = pd.to_numeric(
    merged_pdf["predicted_label"], errors="coerce"
)

print("Model:", MODEL_NAME)
print("Threshold:", THRESHOLD_USED)
print("ML run id:", ML_RUN_ID)
print("Total scored orders:", len(merged_pdf))
print("Months:", merged_pdf["monitoring_period"].nunique())
print("Rows without purchase_timestamp (excluded):", dropped_no_timestamp)


# Cell 3 — Monthly performance metrics
# Metrics are calculated only on rows with a valid binary actual and a
# valid probability in [0, 1]. scored_orders counts ALL rows in the month.
# A month with only one actual class gets null ROC-AUC and PR-AUC instead
# of a misleading value. PR-AUC is average precision over ranked
# predictions (document this when comparing with Phase 8 PR-AUC).
perf_rows = []
for period in sorted(merged_pdf["monitoring_period"].unique()):
    month_pdf = merged_pdf[merged_pdf["monitoring_period"] == period]
    probability = month_pdf["probability"]
    finite_probability = probability.notna() & np.isfinite(
        probability.to_numpy(dtype=float)
    )
    valid_mask = (
        month_pdf["actual"].isin([0, 1])
        & finite_probability
        & (probability >= 0)
        & (probability <= 1)
        & month_pdf["predicted_label"].isin([0, 1])
    )
    valid_pdf = month_pdf[valid_mask]
    y_true = valid_pdf["actual"].astype(int).to_numpy()
    y_pred = valid_pdf["predicted_label"].astype(int).to_numpy()
    y_prob = valid_pdf["probability"].to_numpy(dtype=float)
    if len(y_true) == 0:
        precision = recall = f1 = accuracy = roc_auc = pr_auc = None
    else:
        precision = float(
            precision_score(y_true, y_pred, zero_division=0)
        )
        recall = float(recall_score(y_true, y_pred, zero_division=0))
        f1 = float(f1_score(y_true, y_pred, zero_division=0))
        accuracy = float(accuracy_score(y_true, y_pred))
        if len(np.unique(y_true)) < 2:
            roc_auc = None
            pr_auc = None
        else:
            roc_auc = float(roc_auc_score(y_true, y_prob))
            if y_true.sum() == 0:
                pr_auc = None
            else:
                pr_auc = float(
                    average_precision_score(y_true, y_prob)
                )
    perf_rows.append({
        "monitoring_run_id": MONITORING_RUN_ID,
        "monitored_at": MONITORING_TIMESTAMP,
        "monitoring_period": period,
        "model_name": MODEL_NAME,
        "ml_run_id": ML_RUN_ID,
        "threshold_used": THRESHOLD_USED,
        "scored_orders": len(month_pdf),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": accuracy,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
    })

print("Performance rows:", len(perf_rows))


# Cell 4 — Monthly health metrics
# scored_orders counts ALL rows. High-risk rate comes from the full
# period's risk_category values. Missing/invalid probabilities and missing
# actuals are counted, not silently discarded.
health_rows = []
for period in sorted(merged_pdf["monitoring_period"].unique()):
    month_pdf = merged_pdf[merged_pdf["monitoring_period"] == period]
    probability = month_pdf["probability"]
    finite_probability = probability.notna() & np.isfinite(
        probability.to_numpy(dtype=float)
    )
    valid_probability = probability[
        finite_probability & (probability >= 0) & (probability <= 1)
    ]
    missing_probability_count = int((~finite_probability).sum())
    invalid_probability_count = int(
        (
            finite_probability
            & ((probability < 0) | (probability > 1))
        ).sum()
    )
    valid_actual = month_pdf["actual"][
        month_pdf["actual"].isin([0, 1])
    ]
    missing_actual_count = int(month_pdf["actual"].isna().sum())
    high_risk_orders = int(
        (month_pdf["risk_category"] == "HIGH_RISK").sum()
    )
    health_rows.append({
        "monitoring_run_id": MONITORING_RUN_ID,
        "monitored_at": MONITORING_TIMESTAMP,
        "monitoring_period": period,
        "model_name": MODEL_NAME,
        "ml_run_id": ML_RUN_ID,
        "scored_orders": len(month_pdf),
        "high_risk_orders": high_risk_orders,
        "high_risk_rate_pct": (
            float(high_risk_orders / len(month_pdf) * 100)
            if len(month_pdf) > 0 else None
        ),
        "actual_late_rate_pct": (
            float(valid_actual.mean() * 100)
            if len(valid_actual) > 0 else None
        ),
        "mean_probability": (
            float(valid_probability.mean())
            if len(valid_probability) > 0 else None
        ),
        "median_probability": (
            float(valid_probability.median())
            if len(valid_probability) > 0 else None
        ),
        "min_probability": (
            float(valid_probability.min())
            if len(valid_probability) > 0 else None
        ),
        "max_probability": (
            float(valid_probability.max())
            if len(valid_probability) > 0 else None
        ),
        "missing_probability_count": missing_probability_count,
        "missing_actual_count": missing_actual_count,
        "invalid_probability_count": invalid_probability_count,
    })

print("Health rows:", len(health_rows))


# Cell 5 — Save outputs with explicit schemas
perf_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("monitored_at", TimestampType(), False),
    StructField("monitoring_period", StringType(), False),
    StructField("model_name", StringType(), False),
    StructField("ml_run_id", StringType(), False),
    StructField("threshold_used", DoubleType(), False),
    StructField("scored_orders", IntegerType(), False),
    StructField("precision", DoubleType(), True),
    StructField("recall", DoubleType(), True),
    StructField("f1", DoubleType(), True),
    StructField("accuracy", DoubleType(), True),
    StructField("roc_auc", DoubleType(), True),
    StructField("pr_auc", DoubleType(), True),
])
health_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("monitored_at", TimestampType(), False),
    StructField("monitoring_period", StringType(), False),
    StructField("model_name", StringType(), False),
    StructField("ml_run_id", StringType(), False),
    StructField("scored_orders", IntegerType(), False),
    StructField("high_risk_orders", IntegerType(), False),
    StructField("high_risk_rate_pct", DoubleType(), True),
    StructField("actual_late_rate_pct", DoubleType(), True),
    StructField("mean_probability", DoubleType(), True),
    StructField("median_probability", DoubleType(), True),
    StructField("min_probability", DoubleType(), True),
    StructField("max_probability", DoubleType(), True),
    StructField("missing_probability_count", IntegerType(), False),
    StructField("missing_actual_count", IntegerType(), False),
    StructField("invalid_probability_count", IntegerType(), False),
])
perf_spark_df = spark.createDataFrame(perf_rows, schema=perf_schema)
(
    perf_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(PERF_TABLE)
)
print("Saved:", PERF_TABLE)
health_spark_df = spark.createDataFrame(health_rows, schema=health_schema)
(
    health_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(HEALTH_TABLE)
)
print("Saved:", HEALTH_TABLE)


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
    "NB_Olist_ML_Performance_Monitoring",
    MONITORING_TIMESTAMP,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    len(perf_rows) + len(health_rows),
    f"{len(perf_rows)} monthly periods; performance + health.",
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
saved_perf_df = spark.table(PERF_TABLE)
saved_perf_df = saved_perf_df.filter(
    saved_perf_df["monitoring_run_id"] == MONITORING_RUN_ID
)
saved_health_df = spark.table(HEALTH_TABLE)
saved_health_df = saved_health_df.filter(
    saved_health_df["monitoring_run_id"] == MONITORING_RUN_ID
)
n_periods = merged_pdf["monitoring_period"].nunique()
if saved_perf_df.count() != n_periods:
    raise AssertionError(
        f"Expected {n_periods} performance rows; "
        f"found {saved_perf_df.count()}."
    )
if saved_health_df.count() != n_periods:
    raise AssertionError(
        f"Expected {n_periods} health rows; "
        f"found {saved_health_df.count()}."
    )
saved_perf_pdf = saved_perf_df.toPandas()
saved_health_pdf = saved_health_df.toPandas()
if int(saved_perf_pdf["scored_orders"].sum()) != len(merged_pdf):
    raise AssertionError("Performance scored_orders do not sum to total.")
if int(saved_health_pdf["scored_orders"].sum()) != len(merged_pdf):
    raise AssertionError("Health scored_orders do not sum to total.")
for column_name in ["precision", "recall", "f1", "accuracy", "roc_auc", "pr_auc"]:
    values = saved_perf_pdf[column_name].dropna()
    if ((values < 0) | (values > 1)).any():
        raise AssertionError(f"{column_name} outside [0, 1].")
for column_name in ["high_risk_rate_pct", "actual_late_rate_pct"]:
    values = saved_health_pdf[column_name].dropna()
    if ((values < 0) | (values > 100)).any():
        raise AssertionError(f"{column_name} outside [0, 100].")
print("Total scored orders:", int(saved_perf_pdf["scored_orders"].sum()))
print(
    "Total high-risk orders:",
    int(saved_health_pdf["high_risk_orders"].sum()),
)
print(
    "Total missing probabilities:",
    int(saved_health_pdf["missing_probability_count"].sum()),
)
print(
    "Total invalid probabilities:",
    int(saved_health_pdf["invalid_probability_count"].sum()),
)
print("PASS: performance and health monitoring saved and verified.")
