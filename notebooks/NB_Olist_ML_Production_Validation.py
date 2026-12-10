# Cell 1 — Imports and configuration
# PHASE 9 — SESSION 4: PRODUCTION VALIDATION
# Retrospective temporal stability analysis on historical Olist data
# (2016-2018). NOT live production monitoring.
# Rebuilt to the Phase 9 plan schema. Validates all Phase 9 output
# tables against the source tables, then saves one validation row per
# check. Fails fast if any check fails or no checks ran.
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
VALIDATION_TABLE = "ml_phase9_validation_results"
SCORES_TABLE = "ml_late_delivery_scores"
MONITORING_RUN_ID = str(uuid.uuid4())
CHECKED_AT = datetime.now(timezone.utc).replace(tzinfo=None)

EXPECTED_DRIFT_FEATURES = 27
EXPECTED_MODEL_VERSION = "3"
UPSTREAM_TABLES = [
    DRIFT_TABLE,
    PERF_TABLE,
    HEALTH_TABLE,
    GOVERNANCE_TABLE,
    RECOMMENDATIONS_TABLE,
    RUN_LOG_TABLE,
]
EXPECTED_NOTEBOOKS = [
    "NB_Olist_ML_Data_Drift_Monitoring",
    "NB_Olist_ML_Performance_Monitoring",
    "NB_Olist_ML_Model_Governance",
]

print("Validation run:", MONITORING_RUN_ID)
print("Checked at:", CHECKED_AT)


# Cell 2 — Table existence + source expectations
# Table existence uses the catalog listing, NOT a try/except around
# spark.table() (the plan's original check was wrong as written).
existing_tables = {table.name for table in spark.catalog.listTables()}
checks = []


def add_check(check_name, passed, observed, expected, details=""):
    checks.append({
        "monitoring_run_id": MONITORING_RUN_ID,
        "checked_at": CHECKED_AT,
        "check_name": check_name,
        "status": "PASS" if passed else "FAIL",
        "observed_value": str(observed),
        "expected_value": str(expected),
        "details": details,
    })
    print(f"{'PASS' if passed else 'FAIL'}: {check_name} "
          f"(observed={observed}, expected={expected})")


for table_name in UPSTREAM_TABLES:
    add_check(
        f"table_exists_{table_name}",
        table_name in existing_tables,
        table_name in existing_tables,
        True,
        "Table must exist in the lakehouse catalog.",
    )
missing_tables = [
    table_name
    for table_name in UPSTREAM_TABLES
    if table_name not in existing_tables
]
if missing_tables:
    raise ValueError(f"Missing upstream tables: {missing_tables}")

# Expectations are read from the source scores table, not hardcoded.
scores_pdf = spark.table(SCORES_TABLE).toPandas()
expected_scored_total = len(scores_pdf)
expected_high_risk_total = int(
    (scores_pdf["risk_category"] == "HIGH_RISK").sum()
)
scores_pdf["purchase_timestamp"] = pd.to_datetime(
    scores_pdf["purchase_timestamp"], errors="coerce"
)
expected_months = int(
    scores_pdf["purchase_timestamp"]
    .dt.strftime("%Y-%m").nunique()
)
print("Expected scored orders:", expected_scored_total)
print("Expected high-risk orders:", expected_high_risk_total)
print("Expected months:", expected_months)


# Cell 3 — Drift checks (latest run by monitored_at)
def latest_run_pdf(table_name, timestamp_column):
    table_pdf = spark.table(table_name).toPandas()
    table_pdf[timestamp_column] = pd.to_datetime(
        table_pdf[timestamp_column]
    )
    latest_run_id = table_pdf.sort_values(
        timestamp_column, ascending=False
    ).iloc[0]["monitoring_run_id"]
    return latest_run_id, table_pdf[
        table_pdf["monitoring_run_id"] == latest_run_id
    ].copy()


drift_run_id, latest_drift = latest_run_pdf(
    DRIFT_TABLE, "monitored_at"
)
add_check(
    "drift_latest_run_27_rows",
    len(latest_drift) == EXPECTED_DRIFT_FEATURES,
    len(latest_drift),
    EXPECTED_DRIFT_FEATURES,
    f"Latest drift run {drift_run_id}.",
)
add_check(
    "drift_27_unique_features",
    latest_drift["feature"].nunique() == EXPECTED_DRIFT_FEATURES,
    latest_drift["feature"].nunique(),
    EXPECTED_DRIFT_FEATURES,
)
add_check(
    "drift_valid_statuses",
    latest_drift["drift_status"].isin(
        ["LOW", "MODERATE", "SIGNIFICANT", "NOT_CALCULABLE"]
    ).all(),
    sorted(latest_drift["drift_status"].unique().tolist()),
    ["LOW", "MODERATE", "SIGNIFICANT", "NOT_CALCULABLE"],
)
psi_values = latest_drift["psi"].dropna()
add_check(
    "drift_psi_non_negative",
    bool(((psi_values >= 0).all()) if len(psi_values) > 0 else True),
    f"{len(psi_values)} calculable PSI values",
    "all PSI >= 0",
)


# Cell 4 — Performance + health checks (latest runs)
_, latest_perf = latest_run_pdf(PERF_TABLE, "monitored_at")
add_check(
    "perf_latest_run_months_match",
    len(latest_perf) == expected_months,
    len(latest_perf),
    expected_months,
)
add_check(
    "perf_scored_total",
    int(latest_perf["scored_orders"].sum()) == expected_scored_total,
    int(latest_perf["scored_orders"].sum()),
    expected_scored_total,
)
perf_ranges_ok = True
for column_name in ["precision", "recall", "f1", "accuracy", "roc_auc", "pr_auc"]:
    values = latest_perf[column_name].dropna()
    if ((values < 0) | (values > 1)).any():
        perf_ranges_ok = False
add_check(
    "perf_metric_ranges_0_to_1",
    perf_ranges_ok,
    perf_ranges_ok,
    True,
    "precision/recall/f1/accuracy/roc_auc/pr_auc in [0, 1] or null.",
)

_, latest_health = latest_run_pdf(HEALTH_TABLE, "monitored_at")
add_check(
    "health_latest_run_months_match",
    len(latest_health) == expected_months,
    len(latest_health),
    expected_months,
)
add_check(
    "health_scored_total",
    int(latest_health["scored_orders"].sum()) == expected_scored_total,
    int(latest_health["scored_orders"].sum()),
    expected_scored_total,
)
add_check(
    "health_high_risk_total",
    int(latest_health["high_risk_orders"].sum())
    == expected_high_risk_total,
    int(latest_health["high_risk_orders"].sum()),
    expected_high_risk_total,
)
health_ranges_ok = True
for column_name in ["high_risk_rate_pct", "actual_late_rate_pct"]:
    values = latest_health[column_name].dropna()
    if ((values < 0) | (values > 100)).any():
        health_ranges_ok = False
add_check(
    "health_rate_ranges_0_to_100",
    health_ranges_ok,
    health_ranges_ok,
    True,
    "high_risk_rate_pct/actual_late_rate_pct in [0, 100] or null.",
)


# Cell 5 — Governance + recommendation + run-log checks
_, latest_gov = latest_run_pdf(GOVERNANCE_TABLE, "recorded_at")
add_check(
    "governance_single_record",
    len(latest_gov) == 1,
    len(latest_gov),
    1,
)
add_check(
    "governance_model_version_3",
    str(latest_gov.iloc[0]["model_version"]) == EXPECTED_MODEL_VERSION
    if len(latest_gov) == 1 else False,
    str(latest_gov.iloc[0]["model_version"])
    if len(latest_gov) == 1 else "no record",
    EXPECTED_MODEL_VERSION,
)
add_check(
    "governance_artifact_metadata_exist",
    bool(latest_gov.iloc[0]["artifact_exists"])
    and bool(latest_gov.iloc[0]["metadata_exists"])
    if len(latest_gov) == 1 else False,
    (
        f"artifact={latest_gov.iloc[0]['artifact_exists']}, "
        f"metadata={latest_gov.iloc[0]['metadata_exists']}"
    ) if len(latest_gov) == 1 else "no record",
    "artifact=True, metadata=True",
)

_, latest_rec = latest_run_pdf(RECOMMENDATIONS_TABLE, "recommended_at")
add_check(
    "recommendation_single_record",
    len(latest_rec) == 1,
    len(latest_rec),
    1,
)
add_check(
    "recommendation_no_auto_retraining",
    not bool(latest_rec.iloc[0]["automatic_retraining"])
    if len(latest_rec) == 1 else False,
    bool(latest_rec.iloc[0]["automatic_retraining"])
    if len(latest_rec) == 1 else "no record",
    False,
    "Retraining must never be automatic.",
)

run_log_pdf = spark.table(RUN_LOG_TABLE).toPandas()
successful_notebooks = set(
    run_log_pdf[
        run_log_pdf["status"] == "SUCCESS"
    ]["notebook_name"].unique().tolist()
)
missing_notebooks = [
    name for name in EXPECTED_NOTEBOOKS if name not in successful_notebooks
]
add_check(
    "run_log_all_notebooks_success",
    len(missing_notebooks) == 0,
    sorted(successful_notebooks),
    sorted(EXPECTED_NOTEBOOKS),
    f"Missing SUCCESS entries: {missing_notebooks}"
    if missing_notebooks else "All three notebooks logged SUCCESS.",
)


# Cell 6 — Save validation results + run log
validation_schema = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("checked_at", TimestampType(), False),
    StructField("check_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("observed_value", StringType(), True),
    StructField("expected_value", StringType(), True),
    StructField("details", StringType(), True),
])
validation_spark_df = spark.createDataFrame(
    checks, schema=validation_schema
)
(
    validation_spark_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(VALIDATION_TABLE)
)
print("Saved:", VALIDATION_TABLE)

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
    "NB_Olist_ML_Production_Validation",
    CHECKED_AT,
    datetime.now(timezone.utc).replace(tzinfo=None),
    "SUCCESS",
    len(checks),
    f"{len(checks)} validation checks.",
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


# Cell 7 — Final verification (fail fast)
failed_checks = [
    check["check_name"] for check in checks if check["status"] == "FAIL"
]
if len(checks) == 0:
    raise AssertionError("No validation checks ran.")
if failed_checks:
    raise AssertionError(
        f"{len(failed_checks)}/{len(checks)} checks FAILED: "
        f"{failed_checks}. Fix the failed checks upstream, then rerun."
    )
print(f"PASS: Phase 9 validation complete — {len(checks)}/{len(checks)} checks passed.")
