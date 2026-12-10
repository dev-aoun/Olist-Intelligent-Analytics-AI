# ============================================================
# Cell 1 — Imports and expected values
# ============================================================
# Phase 11 — Integration Verification. Read-only checks against the
# real Lakehouse tables. Nothing here reruns a pipeline, retrains a
# model, or changes any existing table. It writes only its own output
# table (phase11_integration_checks) and one run-log row.
import uuid
import json
import math
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    IntegerType,
)

RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc)

EXPECTED = {
    # GOLD audit
    "total_orders": 99441,
    "delivered_orders": 96478,
    "late_delivered_orders": 7826,
    "late_rate": 0.0811,
    "total_item_value": 13591643.70,
    "total_freight": 2251909.54,
    "total_payment_value": 16008872.12,
    "items_sold": 112650,
    "review_records": 99224,
    "average_review_score": 4.09,
    "average_delivery_days": 12.56,
    "average_delay_days": -11.88,
    "dim_customer": 99441,
    "dim_seller": 3095,
    "dim_product": 32951,
    "dim_date": 1315,
    "fact_order_items": 112650,
    "fact_order_payments": 103886,
    "fact_order_reviews": 99224,
    # PHASE 7 statistics
    "eligible_orders": 95824,
    "late_orders": 7661,
    "on_time_orders": 88163,
    "late_mean_review": 2.57,
    "on_time_mean_review": 4.29,
    "mean_difference": -1.73,
    "cohens_d": -1.45,
    # PHASE 8 ML
    "best_model": "Logistic Regression",
    "pr_auc": 0.0985,
    "roc_auc": 0.7298,
    "f1_tuned": 0.1839,
    "precision_tuned": 0.1063,
    "recall_tuned": 0.6797,
    "threshold_tuned": 0.5629,
    "scored_orders": 96470,
    "high_risk_orders": 21077,
    "feature_count": 27,
    "feature_table_columns": 33,
    # PHASE 9 MLOps monitoring
    "drift_features": 27,
    "drift_significant": 5,
    "drift_moderate": 1,
    "drift_low": 21,
    "top_psi_feature": "purchase_month",
    "top_psi": 6.893,
    "monitoring_periods": 23,
    "low_performance_months": 13,
    "low_pr_auc_months": 8,
    "low_f1_months": 13,
    "health_scored_total": 96470,
    "health_high_risk_total": 21077,
    "governance_status": "REVIEW_REQUIRED",
    "recommendation_status": "RETRAINING_CONSIDERATION",
    "automatic_retraining": False,
    # PHASE 10 GenAI RAG
    "rag_chunks": 40950,
    "qa_questions": 15,
    "uncurated_questions": 0,
    "recall_at_5": 0.6056,
    "recall_at_10": 1.0,
    "mrr": 0.8689,
    "ndcg_at_10": 0.8883,
    "factuality": 1.0,
    "latest_evaluation_rows": 15,
    "validation_checks": 25,
    "validation_failures": 0,
}
# Low-performance thresholds (from Phase 9 NB3, run 095d9992):
# PR-AUC below 80% of 0.0985 = 0.0788, or F1 below 80% of 0.1839 = 0.14712.
PR_AUC_REVIEW_THRESHOLD = 0.0788
F1_REVIEW_THRESHOLD = 0.14712
print("Phase 11 run id:", RUN_ID)
print("Started at (UTC):", STARTED_AT)

# ============================================================
# Cell 2 — Verification helper functions
# ============================================================
CHECKS = []


def check(phase, name, expected, observed, details=""):
    if observed is None:
        passed = False
    elif isinstance(expected, bool):
        passed = observed == expected
    elif isinstance(expected, (int, float)) and not isinstance(expected, bool):
        if isinstance(expected, int):
            passed = observed == expected
        else:
            if any(word in name.lower() for word in [
                "value",
                "freight",
                "payment",
            ]):
                tolerance = 0.01
            else:
                tolerance = 0.001
            passed = abs(float(observed) - float(expected)) <= tolerance
    else:
        passed = str(observed) == str(expected)
    status = "PASS" if passed else "FAIL"
    row = {
        "check_id": str(uuid.uuid4()),
        "phase": str(phase),
        "check_name": str(name),
        "expected_value": str(expected),
        "observed_value": str(observed),
        "status": status,
        "details": str(details),
        "checked_at": datetime.now(timezone.utc),
    }
    CHECKS.append(row)
    print(f"{status} — {phase} — {name} — expected {expected} — observed {observed}")


def latest_run_rows(df, ts_col, run_col):
    """Return only the rows of the latest run (by timestamp) of an
    append-mode table. Never use the table total."""
    latest_ts = df.agg(F.max(ts_col).alias("mx")).first()["mx"]
    latest_run = (
        df.filter(F.col(ts_col) == F.lit(latest_ts))
        .select(run_col)
        .first()[run_col]
    )
    return df.filter(F.col(run_col) == F.lit(latest_run))


# ============================================================
# Cell 3 — Gold audit (reads Gold tables only, never writes them)
# ============================================================
fact_orders = spark.table("fact_orders")
fact_items = spark.table("fact_order_items")
fact_payments = spark.table("fact_order_payments")
fact_reviews = spark.table("fact_order_reviews")
dim_customer = spark.table("dim_customer")
dim_seller = spark.table("dim_seller")
dim_product = spark.table("dim_product")
dim_date = spark.table("dim_date")

total_orders = fact_orders.count()
delivered_df = fact_orders.filter(F.col("order_status") == "delivered")
delivered_orders = delivered_df.count()
late_delivered_orders = delivered_df.filter(
    F.col("late_delivery_flag") == 1
).count()
late_rate = round(late_delivered_orders / delivered_orders, 4)
total_item_value = round(
    float(fact_items.agg(F.sum("price")).first()[0]), 2
)
total_freight = round(
    float(fact_items.agg(F.sum("freight_value")).first()[0]), 2
)
total_payment_value = round(
    float(fact_payments.agg(F.sum("payment_value")).first()[0]), 2
)
items_sold = fact_items.count()
review_records = fact_reviews.count()
average_review_score = round(
    float(fact_reviews.agg(F.avg("review_score")).first()[0]), 2
)
average_delivery_days = round(
    float(fact_orders.agg(F.avg("delivery_days")).first()[0]), 2
)
average_delay_days = round(
    float(fact_orders.agg(F.avg("delay_days")).first()[0]), 2
)

check("Gold", "Total orders", EXPECTED["total_orders"], total_orders)
check("Gold", "Delivered orders", EXPECTED["delivered_orders"], delivered_orders)
check("Gold", "Late delivered orders", EXPECTED["late_delivered_orders"], late_delivered_orders)
check("Gold", "Late delivery rate", EXPECTED["late_rate"], late_rate)
check("Gold", "Total item value", EXPECTED["total_item_value"], total_item_value)
check("Gold", "Total freight", EXPECTED["total_freight"], total_freight)
check("Gold", "Total payment value", EXPECTED["total_payment_value"], total_payment_value)
check("Gold", "Items sold", EXPECTED["items_sold"], items_sold)
check("Gold", "Review records", EXPECTED["review_records"], review_records)
check("Gold", "Average review score", EXPECTED["average_review_score"], average_review_score)
check("Gold", "Average delivery days", EXPECTED["average_delivery_days"], average_delivery_days)
check("Gold", "Average delay days", EXPECTED["average_delay_days"], average_delay_days)
check("Gold", "dim_customer rows", EXPECTED["dim_customer"], dim_customer.count())
check("Gold", "dim_seller rows", EXPECTED["dim_seller"], dim_seller.count())
check("Gold", "dim_product rows", EXPECTED["dim_product"], dim_product.count())
check("Gold", "dim_date rows", EXPECTED["dim_date"], dim_date.count())
check("Gold", "fact_order_items rows", EXPECTED["fact_order_items"], fact_items.count())
check("Gold", "fact_order_payments rows", EXPECTED["fact_order_payments"], fact_payments.count())
check("Gold", "fact_order_reviews rows", EXPECTED["fact_order_reviews"], fact_reviews.count())
print("Gold audit done.")

# ============================================================
# Cell 4 — Phase 7 statistical audit
# ============================================================
# Use the real Phase 7 dataset (analytics_order_review_delivery),
# not a recompute: it already applies the Phase 7 rules (valid
# review scores 1-5, delivered, known flag, delay_days present).
stats = spark.table("analytics_order_review_delivery")
eligible = stats.filter(
    (F.lower(F.col("order_status")) == "delivered")
    & (F.col("late_delivery_flag").isin(0, 1))
    & (F.col("average_review_score").isNotNull())
)
eligible_orders = eligible.count()
group_rows = (
    eligible.groupBy("late_delivery_flag")
    .agg(
        F.count("*").alias("n"),
        F.avg("average_review_score").alias("mean"),
        F.stddev_samp("average_review_score").alias("sd"),
    )
    .collect()
)
by_flag = {int(r["late_delivery_flag"]): r for r in group_rows}
late_row = by_flag[1]
on_time_row = by_flag[0]
late_orders = int(late_row["n"])
on_time_orders = int(on_time_row["n"])
late_mean = round(float(late_row["mean"]), 2)
on_time_mean = round(float(on_time_row["mean"]), 2)
mean_difference = round(float(late_row["mean"]) - float(on_time_row["mean"]), 2)
n1 = int(late_row["n"])
n0 = int(on_time_row["n"])
s1 = float(late_row["sd"])
s0 = float(on_time_row["sd"])
pooled_sd = math.sqrt(((n1 - 1) * s1 * s1 + (n0 - 1) * s0 * s0) / (n1 + n0 - 2))
cohens_d = round((float(late_row["mean"]) - float(on_time_row["mean"])) / pooled_sd, 2)

check("Phase 7", "Eligible orders", EXPECTED["eligible_orders"], eligible_orders)
check("Phase 7", "Late orders", EXPECTED["late_orders"], late_orders)
check("Phase 7", "On-time orders", EXPECTED["on_time_orders"], on_time_orders)
check("Phase 7", "Late mean review", EXPECTED["late_mean_review"], late_mean)
check("Phase 7", "On-time mean review", EXPECTED["on_time_mean_review"], on_time_mean)
check("Phase 7", "Mean review difference", EXPECTED["mean_difference"], mean_difference)
check("Phase 7", "Cohen's d", EXPECTED["cohens_d"], cohens_d)
print("Phase 7 audit done.")

# ============================================================
# Cell 5 — Phase 8 ML audit
# ============================================================
ml_results = spark.table("ml_model_results")
ml_scores = spark.table("ml_late_delivery_scores")
ml_features = spark.table("analytics_ml_features")

# Best non-Dummy model by test PR-AUC. "Dummy most_frequent" and
# "Dummy stratified" start with "Dummy", so exclude by prefix.
best_row = (
    ml_results.filter(~F.col("model_name").like("Dummy%"))
    .orderBy(F.col("pr_auc").desc())
    .first()
)
best_model = best_row["model_name"]
pr_auc = round(float(best_row["pr_auc"]), 4)
roc_auc = round(float(best_row["roc_auc"]), 4)
f1_tuned = round(float(best_row["f1_tuned"]), 4)
precision_tuned = round(float(best_row["precision_tuned"]), 4)
recall_tuned = round(float(best_row["recall_tuned"]), 4)
threshold_tuned = round(float(best_row["threshold_tuned"]), 4)
scored_orders = ml_scores.select("order_id").distinct().count()
high_risk_orders = (
    ml_scores.filter(F.col("risk_category") == "HIGH_RISK")
    .select("order_id")
    .distinct()
    .count()
)
# Feature count: the table has 33 columns; 6 are metadata, not
# features (verified from the real Phase 8 notebook file):
# order_id, order_purchase_timestamp, late_delivery_flag (target),
# split, ml_run_id, ml_processed_at. 33 - 6 = 27 features.
METADATA_COLUMNS = {
    "order_id",
    "order_purchase_timestamp",
    "late_delivery_flag",
    "split",
    "ml_run_id",
    "ml_processed_at",
}
feature_columns = [c for c in ml_features.columns if c not in METADATA_COLUMNS]

check("Phase 8", "Best model", EXPECTED["best_model"], best_model)
check("Phase 8", "Best model PR-AUC", EXPECTED["pr_auc"], pr_auc)
check("Phase 8", "Best model ROC-AUC", EXPECTED["roc_auc"], roc_auc)
check("Phase 8", "Best model F1 tuned", EXPECTED["f1_tuned"], f1_tuned)
check("Phase 8", "Best model precision tuned", EXPECTED["precision_tuned"], precision_tuned)
check("Phase 8", "Best model recall tuned", EXPECTED["recall_tuned"], recall_tuned)
check("Phase 8", "Best model threshold tuned", EXPECTED["threshold_tuned"], threshold_tuned)
check("Phase 8", "Scored orders", EXPECTED["scored_orders"], scored_orders)
check("Phase 8", "High-risk orders", EXPECTED["high_risk_orders"], high_risk_orders)
check("Phase 8", "Feature count", EXPECTED["feature_count"], len(feature_columns),
      details="features: " + ", ".join(sorted(feature_columns)))
check("Phase 8", "Feature table columns", EXPECTED["feature_table_columns"], len(ml_features.columns))
print("Phase 8 audit done.")

# ============================================================
# Cell 6 — Phase 9 MLOps audit (latest run of each table only)
# ============================================================
drift = spark.table("ml_data_drift_monitoring")
performance = spark.table("ml_performance_monitoring")
health = spark.table("ml_model_health_monitoring")
governance = spark.table("ml_model_governance")
recommendations = spark.table("ml_retraining_recommendations")

latest_drift = latest_run_rows(drift, "monitored_at", "monitoring_run_id")
latest_perf = latest_run_rows(performance, "monitored_at", "monitoring_run_id")
latest_health = latest_run_rows(health, "monitored_at", "monitoring_run_id")
latest_gov = latest_run_rows(governance, "recorded_at", "monitoring_run_id")
latest_rec = latest_run_rows(recommendations, "recommended_at", "monitoring_run_id")

drift_features = latest_drift.count()
drift_significant = latest_drift.filter(F.col("drift_status") == "SIGNIFICANT").count()
drift_moderate = latest_drift.filter(F.col("drift_status") == "MODERATE").count()
drift_low = latest_drift.filter(F.col("drift_status") == "LOW").count()
top_psi_row = latest_drift.orderBy(F.col("psi").desc()).first()
top_psi_feature = top_psi_row["feature"]
top_psi = round(float(top_psi_row["psi"]), 3)
monitoring_periods = latest_perf.select("monitoring_period").distinct().count()
low_months = (
    latest_perf.filter(
        (F.col("pr_auc") < PR_AUC_REVIEW_THRESHOLD)
        | (F.col("f1") < F1_REVIEW_THRESHOLD)
    )
    .select("monitoring_period")
    .distinct()
    .count()
)
low_pr_months = (
    latest_perf.filter(F.col("pr_auc") < PR_AUC_REVIEW_THRESHOLD)
    .select("monitoring_period")
    .distinct()
    .count()
)
low_f1_months = (
    latest_perf.filter(F.col("f1") < F1_REVIEW_THRESHOLD)
    .select("monitoring_period")
    .distinct()
    .count()
)
health_scored_total = int(latest_health.agg(F.sum("scored_orders")).first()[0])
health_high_risk_total = int(latest_health.agg(F.sum("high_risk_orders")).first()[0])
gov_row = latest_gov.first()
gov_status = gov_row["governance_status"]
rec_row = latest_rec.first()
rec_status = rec_row["recommendation_status"]
auto_retrain = bool(rec_row["automatic_retraining"])

check("Phase 9", "Drift features", EXPECTED["drift_features"], drift_features)
check("Phase 9", "Significant drift features", EXPECTED["drift_significant"], drift_significant)
check("Phase 9", "Moderate drift features", EXPECTED["drift_moderate"], drift_moderate)
check("Phase 9", "Low drift features", EXPECTED["drift_low"], drift_low)
check("Phase 9", "Top PSI feature", EXPECTED["top_psi_feature"], top_psi_feature)
check("Phase 9", "Top PSI value", EXPECTED["top_psi"], top_psi,
      details="purchase_month PSI is an artifact of the temporal 80/20 split, not a data problem")
check("Phase 9", "Monitoring periods", EXPECTED["monitoring_periods"], monitoring_periods)
check("Phase 9", "Low-performance months", EXPECTED["low_performance_months"], low_months,
      details="month counts as low if PR-AUC < 0.0788 or F1 < 0.14712")
check("Phase 9", "Low PR-AUC months", EXPECTED["low_pr_auc_months"], low_pr_months)
check("Phase 9", "Low F1 months", EXPECTED["low_f1_months"], low_f1_months)
check("Phase 9", "Health scored total", EXPECTED["health_scored_total"], health_scored_total)
check("Phase 9", "Health high-risk total", EXPECTED["health_high_risk_total"], health_high_risk_total)
check("Phase 9", "Governance status", EXPECTED["governance_status"], gov_status)
check("Phase 9", "Recommendation status", EXPECTED["recommendation_status"], rec_status)
check("Phase 9", "Automatic retraining", EXPECTED["automatic_retraining"], auto_retrain)
print("Phase 9 audit done.")

# ============================================================
# Cell 7 — Phase 10 GenAI RAG audit (latest run only)
# ============================================================
rag_chunks = spark.table("genai_review_chunks")
rag_qa = spark.table("genai_rag_qa_pairs")
rag_eval = spark.table("genai_rag_evaluation")
rag_validation = spark.table("genai_phase10_validation_results")

chunk_count = rag_chunks.count()
qa_questions = rag_qa.select("qa_id").distinct().count()
uncurated = rag_qa.filter(
    F.col("expected_answer").isNull()
    | (F.trim(F.col("expected_answer")) == "")
    | F.col("relevant_review_record_keys").isNull()
    | (F.trim(F.col("relevant_review_record_keys")) == "")
).count()
latest_eval = latest_run_rows(rag_eval, "evaluated_at", "evaluation_run_id")
latest_eval_rows = latest_eval.count()
eval_means = latest_eval.agg(
    F.avg("recall_at_5").alias("r5"),
    F.avg("recall_at_10").alias("r10"),
    F.avg("reciprocal_rank").alias("mrr"),
    F.avg("ndcg_at_10").alias("ndcg"),
    F.avg("factuality_rate").alias("fact"),
).first()
recall_at_5 = round(float(eval_means["r5"]), 4)
recall_at_10 = round(float(eval_means["r10"]), 4)
mrr = round(float(eval_means["mrr"]), 4)
ndcg_at_10 = round(float(eval_means["ndcg"]), 4)
factuality = round(float(eval_means["fact"]), 4)
latest_val = latest_run_rows(rag_validation, "checked_at", "validation_run_id")
validation_checks = latest_val.count()
validation_failures = latest_val.filter(F.col("status") != "PASS").count()

check("Phase 10", "RAG chunks", EXPECTED["rag_chunks"], chunk_count)
check("Phase 10", "QA questions", EXPECTED["qa_questions"], qa_questions)
check("Phase 10", "Uncurated questions", EXPECTED["uncurated_questions"], uncurated)
check("Phase 10", "Recall@5", EXPECTED["recall_at_5"], recall_at_5)
check("Phase 10", "Recall@10", EXPECTED["recall_at_10"], recall_at_10)
check("Phase 10", "MRR", EXPECTED["mrr"], mrr)
check("Phase 10", "nDCG@10", EXPECTED["ndcg_at_10"], ndcg_at_10)
check("Phase 10", "Factuality", EXPECTED["factuality"], factuality)
check("Phase 10", "Latest evaluation rows", EXPECTED["latest_evaluation_rows"], latest_eval_rows,
      details="evaluation table total is 60 rows (4 runs); this checks the latest run only")
check("Phase 10", "Validation checks", EXPECTED["validation_checks"], validation_checks)
check("Phase 10", "Validation failures", EXPECTED["validation_failures"], validation_failures)
print("Phase 10 audit done.")

# ============================================================
# Cell 8 — Save results and one monitoring run-log row
# ============================================================
CHECK_SCHEMA = StructType([
    StructField("check_id", StringType(), False),
    StructField("phase", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("expected_value", StringType(), True),
    StructField("observed_value", StringType(), True),
    StructField("status", StringType(), False),
    StructField("details", StringType(), True),
    StructField("checked_at", TimestampType(), False),
])
checks_df = spark.createDataFrame(CHECKS, schema=CHECK_SCHEMA)
checks_df.write.format("delta").mode("overwrite").saveAsTable(
    "phase11_integration_checks"
)
total_checks = len(CHECKS)
pass_count = sum(1 for row in CHECKS if row["status"] == "PASS")
fail_count = sum(1 for row in CHECKS if row["status"] == "FAIL")
run_status = "SUCCESS" if fail_count == 0 else "FAIL"
print(f"Saved phase11_integration_checks: {total_checks} rows")
print(f"PASS: {pass_count} | FAIL: {fail_count}")

RUN_LOG_SCHEMA = StructType([
    StructField("monitoring_run_id", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("rows_written", IntegerType(), False),
    StructField("details", StringType(), True),
])
run_log_row = [{
    "monitoring_run_id": RUN_ID,
    "notebook_name": "NB_Olist_Phase11_Integration_Checks",
    "started_at": STARTED_AT,
    "completed_at": datetime.now(timezone.utc),
    "status": run_status,
    "rows_written": total_checks,
    "details": f"Phase 11 integration checks: {pass_count}/{total_checks} PASS",
}]
run_log_df = spark.createDataFrame(run_log_row, schema=RUN_LOG_SCHEMA)
run_log_df.write.format("delta").mode("append").saveAsTable(
    "ml_monitoring_run_log"
)
print("PASS: Phase 11 execution logged.")

# ============================================================
# Cell 9 — Final assertion
# ============================================================
failed_checks = [
    row["check_name"]
    for row in CHECKS
    if row["status"] != "PASS"
]
print("========================================")
print("FINAL PHASE 11 RESULT")
print("========================================")
print(f"Total checks: {len(CHECKS)}")
print(f"PASS: {len(CHECKS) - len(failed_checks)}")
print(f"FAIL: {len(failed_checks)}")
if failed_checks:
    print("Failed checks:")
    for name in failed_checks:
        print(f"- {name}")
    raise AssertionError(
        "Phase 11 integration verification FAILED. "
        "Review phase11_integration_checks. "
        "Do not change expected values merely to obtain PASS."
    )
print("PASS — All automated integration checks passed.")
