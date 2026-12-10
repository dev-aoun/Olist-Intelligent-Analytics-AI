# Cell 1 — Imports and configuration
# PHASE 9 — SESSION 1: DATA DRIFT MONITORING
# Retrospective temporal stability analysis on historical Olist data
# (2016-2018). NOT live production drift monitoring.
# Rebuilt to the Phase 9 plan schema: monitored_at / feature /
# reference_missing_pct (percent, not rate).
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

FEATURE_TABLE = "analytics_ml_features"
OUTPUT_TABLE = "ml_data_drift_monitoring"
RUN_LOG_TABLE = "ml_monitoring_run_log"
MONITORING_RUN_ID = str(uuid.uuid4())
MONITORING_TIMESTAMP = datetime.now(timezone.utc).replace(tzinfo=None)

NUMERIC_FEATURES = [
    "order_item_count", "order_item_value", "order_freight_value",
    "payment_record_count", "order_payment_value", "estimated_days",
    "distinct_sellers", "distinct_products", "distinct_categories",
    "items_total_price", "items_total_freight", "avg_item_price",
    "max_item_price", "total_weight_g", "max_length_cm",
    "avg_product_photos_qty", "max_installments", "distinct_payment_types",
    "purchase_month", "purchase_dayofweek", "purchase_hour", "is_weekend",
    "freight_ratio", "freight_per_item",
]
CATEGORICAL_FEATURES = [
    "customer_region", "dominant_category", "dominant_payment_type",
]
EXPECTED_FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES

# PSI thresholds (project heuristics, not proof of model failure)
PSI_LOW = 0.10
PSI_SIGNIFICANT = 0.20

print("Monitoring run:", MONITORING_RUN_ID)
print("Monitoring timestamp:", MONITORING_TIMESTAMP)
print("Expected features:", len(EXPECTED_FEATURES))


# Cell 2 — PSI functions
# Missing values are treated as a separate category: for numeric features
# the missing count is an extra bin; for categorical features nulls become
# the "MISSING" category. Missing rates are also reported separately.
def calculate_psi_from_counts(reference_counts, comparison_counts):
    reference_counts = np.asarray(reference_counts, dtype=float)
    comparison_counts = np.asarray(comparison_counts, dtype=float)
    if len(reference_counts) != len(comparison_counts):
        raise ValueError("PSI count arrays must have equal lengths.")
    if len(reference_counts) == 0:
        raise ValueError("PSI cannot be calculated with empty counts.")
    epsilon = 0.0001
    reference_pct = reference_counts / max(reference_counts.sum(), 1)
    comparison_pct = comparison_counts / max(comparison_counts.sum(), 1)
    reference_pct = np.clip(reference_pct, epsilon, None)
    comparison_pct = np.clip(comparison_pct, epsilon, None)
    psi_value = np.sum(
        (comparison_pct - reference_pct)
        * np.log(comparison_pct / reference_pct)
    )
    return float(psi_value)


def calculate_numeric_psi(reference_series, comparison_series):
    reference_numeric = pd.to_numeric(reference_series, errors="coerce")
    comparison_numeric = pd.to_numeric(comparison_series, errors="coerce")
    reference_non_null = reference_numeric.dropna()
    comparison_non_null = comparison_numeric.dropna()
    if len(reference_non_null) == 0:
        return None
    quantiles = np.linspace(0, 1, 11)
    edges = np.unique(np.quantile(reference_non_null, quantiles))
    if len(edges) < 2:
        # Reference has no variation: PSI is not calculable.
        return None
    edges = edges.astype(float)
    edges[0] = -np.inf
    edges[-1] = np.inf
    reference_counts = (
        pd.cut(reference_non_null, bins=edges)
        .value_counts(sort=False)
        .sort_index()
        .to_numpy(dtype=float)
    )
    comparison_counts = (
        pd.cut(comparison_non_null, bins=edges)
        .value_counts(sort=False)
        .sort_index()
        .to_numpy(dtype=float)
    )
    # Append the missing count as a separate category bin.
    reference_counts = np.append(
        reference_counts, float(reference_numeric.isna().sum())
    )
    comparison_counts = np.append(
        comparison_counts, float(comparison_numeric.isna().sum())
    )
    return calculate_psi_from_counts(reference_counts, comparison_counts)


def calculate_categorical_psi(reference_series, comparison_series):
    reference_values = reference_series.fillna("MISSING").astype(str)
    comparison_values = comparison_series.fillna("MISSING").astype(str)
    reference_counts = reference_values.value_counts()
    comparison_counts = comparison_values.value_counts()
    categories = reference_counts.index.union(comparison_counts.index)
    reference_array = reference_counts.reindex(
        categories, fill_value=0
    ).to_numpy(dtype=float)
    comparison_array = comparison_counts.reindex(
        categories, fill_value=0
    ).to_numpy(dtype=float)
    return calculate_psi_from_counts(reference_array, comparison_array)


def get_drift_status(psi_value):
    if psi_value is None:
        return "NOT_CALCULABLE"
    if psi_value < PSI_LOW:
        return "LOW"
    if psi_value <= PSI_SIGNIFICANT:
        return "MODERATE"
    return "SIGNIFICANT"


# Cell 3 — Load source and build temporal populations
source_df = spark.table(FEATURE_TABLE)
required_columns = [
    "order_id",
    "order_purchase_timestamp",
] + EXPECTED_FEATURES
missing_columns = [
    column_name
    for column_name in required_columns
    if column_name not in source_df.columns
]
if missing_columns:
    raise ValueError(
        f"Missing required feature-table columns: {missing_columns}"
    )
source_pdf = source_df.select(*required_columns).toPandas()
if source_pdf.empty:
    raise ValueError("Feature table is empty.")
if source_pdf["order_id"].isna().any():
    raise ValueError("Feature table contains null order_id values.")
if source_pdf["order_id"].duplicated().any():
    raise ValueError("Feature table must contain one row per order_id.")
source_pdf["order_purchase_timestamp"] = pd.to_datetime(
    source_pdf["order_purchase_timestamp"], errors="coerce"
)
source_pdf = source_pdf.dropna(subset=["order_purchase_timestamp"])
source_pdf = source_pdf.sort_values(
    "order_purchase_timestamp"
).reset_index(drop=True)
if len(source_pdf) < 100:
    raise ValueError("Insufficient records for a meaningful temporal comparison.")

split_index = int(len(source_pdf) * 0.80)
reference_pdf = source_pdf.iloc[:split_index].copy()
comparison_pdf = source_pdf.iloc[split_index:].copy()
if reference_pdf.empty or comparison_pdf.empty:
    raise ValueError("Reference or comparison period is empty.")

print("Total feature rows:", len(source_pdf))
print(
    "Reference rows:", len(reference_pdf),
    "| from", reference_pdf["order_purchase_timestamp"].min(),
    "to", reference_pdf["order_purchase_timestamp"].max(),
)
print(
    "Comparison rows:", len(comparison_pdf),
    "| from", comparison_pdf["order_purchase_timestamp"].min(),
    "to", comparison_pdf["order_purchase_timestamp"].max(),
)


# Cell 4 — Calculate feature-level drift
drift_rows = []
for feature_name in NUMERIC_FEATURES:
    reference_values = reference_pdf[feature_name]
    comparison_values = comparison_pdf[feature_name]
    psi_value = calculate_numeric_psi(
        reference_values,
        comparison_values,
    )
    reference_missing_pct = float(reference_values.isna().mean() * 100)
    comparison_missing_pct = float(comparison_values.isna().mean() * 100)
    drift_rows.append({
        "monitoring_run_id": MONITORING_RUN_ID,
        "monitored_at": MONITORING_TIMESTAMP,
        "feature": feature_name,
        "feature_type": "NUMERIC",
        "psi": psi_value,
        "drift_status": get_drift_status(psi_value),
        "reference_rows": len(reference_pdf),
        "comparison_rows": len(comparison_pdf),
        "reference_missing_pct": reference_missing_pct,
        "comparison_missing_pct": comparison_missing_pct,
    })
for feature_name in CATEGORICAL_FEATURES:
    reference_values = reference_pdf[feature_name]
    comparison_values = comparison_pdf[feature_name]
    psi_value = calculate_categorical_psi(
        reference_values,
        comparison_values,
    )
    reference_missing_pct = float(reference_values.isna().mean() * 100)
    comparison_missing_pct = float(comparison_values.isna().mean() * 100)
    drift_rows.append({
        "monitoring_run_id": MONITORING_RUN_ID,
        "monitored_at": MONITORING_TIMESTAMP,
        "feature": feature_name,
        "feature_type": "CATEGORICAL",
        "psi": psi_value,
        "drift_status": get_drift_status(psi_value),
        "reference_rows": len(reference_pdf),
        "comparison_rows": len(comparison_pdf),
        "reference_missing_pct": reference_missing_pct,
        "comparison_missing_pct": comparison_missing_pct,
    })

print("Drift rows:", len(drift_rows))


# Cell 5 — Save output with explicit schema
drift_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("monitored_at", TimestampType(), False),
    StructField("feature", StringType(), False),
    StructField("feature_type", StringType(), False),
    StructField("psi", DoubleType(), True),
    StructField("drift_status", StringType(), False),
    StructField("reference_rows", IntegerType(), False),
    StructField("comparison_rows", IntegerType(), False),
    StructField("reference_missing_pct", DoubleType(), False),
    StructField("comparison_missing_pct", DoubleType(), False),
])
drift_spark_df = spark.createDataFrame(
    drift_rows,
    schema=drift_schema,
)
(
    drift_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(OUTPUT_TABLE)
)
print("Saved:", OUTPUT_TABLE)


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
    "NB_Olist_ML_Data_Drift_Monitoring",
    MONITORING_TIMESTAMP,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    len(drift_rows),
    "27 features; earliest 80 percent compared with latest 20 percent.",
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
# NOTE: load the table ONCE. Calling spark.table() twice and mixing the
# column from the second load into a filter on the first load makes Spark
# fail with MISSING_ATTRIBUTES (the column belongs to a different plan).
saved_drift_df = spark.table(OUTPUT_TABLE)
saved_drift_df = saved_drift_df.filter(
    saved_drift_df["monitoring_run_id"] == MONITORING_RUN_ID
)
saved_count = saved_drift_df.count()
if saved_count != 27:
    raise AssertionError(
        f"Expected 27 saved drift rows; found {saved_count}."
    )
if saved_drift_df.select("feature").distinct().count() != 27:
    raise AssertionError("Drift output does not contain 27 unique features.")
if saved_drift_df.filter(
    ~saved_drift_df["drift_status"].isin(
        "LOW",
        "MODERATE",
        "SIGNIFICANT",
        "NOT_CALCULABLE",
    )
).count() > 0:
    raise AssertionError("Unexpected drift status found.")
print("PASS: 27 feature drift records saved and verified.")
