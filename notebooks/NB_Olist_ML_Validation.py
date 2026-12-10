# ============================================================
# NB_Olist_ML_Validation — Phase 8: independent validation
# Fabric notebook (PySpark). Lakehouse: LH_Olist_Commerce.
# Workspace: Olist-Intelligent-Analytics-AI.
# ------------------------------------------------------------
# 12 checks, ALL must PASS. If a check fails, fix the data
# or the model — never change the check.
# (13 checks after the batch-scoring table was added.)
# This notebook only READS the Phase 8 tables. It never
# retrains a model and never changes a result.
# ============================================================

# Cell 1 — Setup and table existence
from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

validation_run_id = str(uuid.uuid4())
validation_timestamp = datetime.now(timezone.utc).isoformat()
output_tables = [
    "analytics_ml_features",
    "ml_model_results",
    "ml_predictions",
    "ml_feature_importance",
    "ml_late_delivery_scores",
    "ml_run_log",
]
available_tables = set(row.tableName for row in spark.sql("SHOW TABLES").collect())
missing = [table for table in output_tables if table not in available_tables]
if missing:
    raise Exception(f"Missing ML output tables: {missing}")
print("All Phase 8 output tables exist.")

# Cell 2 — Leakage check: no forbidden column in the feature table
FORBIDDEN_COLUMNS = [
    "delivery_days",
    "delay_days",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_status",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp",
]
feature_columns = spark.table("analytics_ml_features").columns
leaked_columns = [c for c in FORBIDDEN_COLUMNS if c in feature_columns]
print("Forbidden columns found in features:", leaked_columns if leaked_columns else "none")

# Cell 3 — Split integrity: disjoint ids, time order, valid values
features = spark.table("analytics_ml_features")
train_ids = features.filter(F.col("split") == "train").select("order_id")
validation_ids = features.filter(F.col("split") == "validation").select("order_id")
test_ids = features.filter(F.col("split") == "test").select("order_id")
train_validation_overlap = train_ids.intersect(validation_ids).count()
train_test_overlap = train_ids.intersect(test_ids).count()
validation_test_overlap = validation_ids.intersect(test_ids).count()
total_overlap = train_validation_overlap + train_test_overlap + validation_test_overlap
print("Split overlaps (must all be 0):", total_overlap)
train_max_date = features.filter(F.col("split") == "train").agg(F.max("order_purchase_timestamp")).collect()[0][0]
validation_min_date = features.filter(F.col("split") == "validation").agg(F.min("order_purchase_timestamp")).collect()[0][0]
validation_max_date = features.filter(F.col("split") == "validation").agg(F.max("order_purchase_timestamp")).collect()[0][0]
test_min_date = features.filter(F.col("split") == "test").agg(F.min("order_purchase_timestamp")).collect()[0][0]
time_order_ok = train_max_date <= validation_min_date and validation_max_date <= test_min_date
print("Train max date:", train_max_date)
print("Validation min date:", validation_min_date)
print("Validation max date:", validation_max_date)
print("Test min date:", test_min_date)
print("Time order respected:", time_order_ok)
invalid_split_values = features.filter(~F.col("split").isin("train", "validation", "test")).count()
print("Invalid split values:", invalid_split_values)
null_target_count = features.filter(F.col("late_delivery_flag").isNull()).count()
print("Null targets in feature table:", null_target_count)

# Cell 4 — Metrics and predictions checks
results = spark.table("ml_model_results")
invalid_metrics = (
    results
    .filter((F.col("pr_auc") < 0) | (F.col("pr_auc") > 1)
            | (F.col("roc_auc") < 0) | (F.col("roc_auc") > 1)
            | (F.col("f1_tuned") < 0) | (F.col("f1_tuned") > 1)
            | (F.col("precision_tuned") < 0) | (F.col("precision_tuned") > 1)
            | (F.col("recall_tuned") < 0) | (F.col("recall_tuned") > 1))
    .count()
)
print("Invalid metric values:", invalid_metrics)
best_pr_auc = results.filter(~F.col("model_name").like("Dummy%")).agg(F.max("pr_auc")).collect()[0][0]
dummy_pr_auc = results.filter(F.col("model_name").like("Dummy%")).agg(F.max("pr_auc")).collect()[0][0]
print("Best real model PR-AUC:", best_pr_auc)
print("Best Dummy PR-AUC:", dummy_pr_auc)
print("Best beats Dummy:", best_pr_auc > dummy_pr_auc)
display(results.orderBy(F.desc("pr_auc")))

predictions = spark.table("ml_predictions")
test_size = features.filter(F.col("split") == "test").count()
print("Test rows in features:", test_size)
print("Prediction rows:", predictions.count())
null_prediction_count = predictions.filter(
    F.col("order_id").isNull()
    | F.col("predicted_probability").isNull()
    | F.col("predicted_label").isNull()
).count()
print("Nulls in predictions:", null_prediction_count)
invalid_proba_count = predictions.filter(
    (F.col("predicted_probability") < 0) | (F.col("predicted_probability") > 1)
).count()
print("Probabilities outside [0, 1]:", invalid_proba_count)

importance = spark.table("ml_feature_importance")
print("Feature importance rows:", importance.count())
scores = spark.table("ml_late_delivery_scores")
feature_row_count = features.count()
print("Batch score rows:", scores.count(), "| feature rows:", feature_row_count)
null_score_proba = scores.filter(F.col("late_delivery_probability").isNull()).count()
invalid_score_proba = scores.filter(
    (F.col("late_delivery_probability") < 0) | (F.col("late_delivery_probability") > 1)
).count()
print("Null batch probabilities:", null_score_proba)
print("Batch probabilities outside [0, 1]:", invalid_score_proba)
run_log = spark.table("ml_run_log")
success_log_rows = run_log.filter(F.col("run_status") == "SUCCESS").count()
print("Run log SUCCESS rows:", success_log_rows)

# Cell 5 — Save the validation results
checks = [
    ("all_output_tables_exist", len(missing) == 0),
    ("no_leakage_columns", len(leaked_columns) == 0),
    ("split_ids_disjoint", total_overlap == 0),
    ("split_time_order_respected", time_order_ok),
    ("split_values_valid", invalid_split_values == 0),
    ("metrics_in_range", invalid_metrics == 0),
    ("best_beats_dummy", best_pr_auc > dummy_pr_auc),
    ("predictions_match_test_size", predictions.count() == test_size),
    ("predictions_no_nulls", null_prediction_count == 0 and invalid_proba_count == 0),
    ("feature_importance_available", importance.count() > 0),
    ("batch_scores_complete", scores.count() == feature_row_count and null_score_proba == 0 and invalid_score_proba == 0),
    ("run_log_complete", success_log_rows >= 5),
    ("ml_features_no_null_target", null_target_count == 0),
]
validation_rows = [
    (validation_run_id, name, "PASS" if passed else "FAIL", validation_timestamp)
    for name, passed in checks
]
validation_schema = """validation_run_id STRING,check_name STRING,status STRING,validation_timestamp STRING"""
validation_df = spark.createDataFrame(validation_rows, schema=validation_schema)
(validation_df.write.format("delta").mode("append").saveAsTable("ml_validation_results"))
print("Saved ml_validation_results")
display(validation_df)

# Cell 6 — Final gate
display(spark.table("ml_validation_results").filter(F.col("validation_run_id") == validation_run_id))
print("Validation run:", validation_run_id)
print("Validation completed:", validation_timestamp)
passed_count = validation_df.filter(F.col("status") == "PASS").count()
failed_count = validation_df.filter(F.col("status") == "FAIL").count()
print("Passed:", passed_count)
print("Failed:", failed_count)
print("ALL 13 CHECKS MUST PASS. If any check is FAIL, fix")
print("the data or the model - never change the check.")
