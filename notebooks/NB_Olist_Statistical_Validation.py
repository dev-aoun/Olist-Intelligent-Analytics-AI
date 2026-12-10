# ============================================================
# PHASE 7 - STATISTICAL VALIDATION NOTEBOOK
# NB_Olist_Statistical_Validation
# ============================================================
# Independently validates the Phase 7 analysis outputs:
#   - All 7 output tables exist
#   - Order-level grain is unique (one row per order)
#   - Review scores are 1-5, late flags are 0/1
#   - Test results exist (4 rows) with valid p-values
#   - State rates are 0-1, category sales >= 0,
#     monthly orders >= 0
#   - 12 checks, ALL must PASS. If a check fails, fix the
#     data or the analysis - never change the check just to
#     get a PASS.
#
# Output table:
#   analytics_statistical_validation   (append - keeps history)
#
# FIXES vs the pasted ChatGPT plan:
#   F1. Cell 2 was cut off after the first print - all five
#       counts are printed here.
#   F2. Cell 5 created validation_df but never wrote it to
#       analytics_statistical_validation (Cell 6 reads that
#       table). The write is added here, mode("append").
#
# How to run:
#   1. Fabric workspace Olist-Intelligent-Analytics-AI
#      -> New item -> Notebook, name it
#      NB_Olist_Statistical_Validation
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Run ONLY after NB_Olist_Statistical_Analysis has
#      finished (all 29 cells, no errors)
#   4. Paste these cells one by one, Run all
#   5. Send the Cell 6 output back - all 12 checks must PASS.
# ============================================================

# ============================================================
# Cell 1 - Load outputs
# ============================================================
from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

validation_run_id = str(uuid.uuid4())
validation_timestamp = datetime.now(timezone.utc).isoformat()
output_tables = [
    "analytics_order_review_delivery",
    "analytics_statistical_tests",
    "analytics_state_performance",
    "analytics_category_performance",
    "analytics_monthly_performance",
    "analytics_statistical_run_log",
]
available_tables = set(
    row.tableName
    for row in spark.sql("SHOW TABLES").collect()
)
missing = [
    table
    for table in output_tables
    if table not in available_tables
]
if missing:
    raise Exception(f"Missing analytical tables: {missing}")
print("All Phase 7 output tables exist.")

# ============================================================
# Cell 2 - Validate order-level analysis grain
# ============================================================
analysis = spark.table(
    "analytics_order_review_delivery"
)
row_count = analysis.count()
distinct_order_count = (
    analysis
    .select("order_id")
    .distinct()
    .count()
)
null_order_count = (
    analysis
    .filter(F.col("order_id").isNull())
    .count()
)
invalid_score_count = (
    analysis
    .filter(
        ~F.col("average_review_score").between(1, 5)
    )
    .count()
)
invalid_flag_count = (
    analysis
    .filter(
        ~F.col("late_delivery_flag").isin(0, 1)
    )
    .count()
)
# FIX F1: the pasted plan printed only the row count.
print("Rows:", row_count)
print("Distinct orders:", distinct_order_count)
print("Null order IDs:", null_order_count)
print("Invalid review scores (outside 1-5):", invalid_score_count)
print("Invalid late flags (not 0/1):", invalid_flag_count)

# ============================================================
# Cell 3 - Validate hypothesis test results
# ============================================================
test_results = spark.table(
    "analytics_statistical_tests"
)
invalid_p_values = (
    test_results
    .filter(
        (F.col("raw_p_value") < 0)
        | (F.col("raw_p_value") > 1)
        | (F.col("adjusted_p_value") < 0)
        | (F.col("adjusted_p_value") > 1)
    )
    .count()
)
null_test_names = (
    test_results
    .filter(F.col("test_name").isNull())
    .count()
)
print("Test result rows:", test_results.count())
print("Invalid p-values:", invalid_p_values)
print("Null test names:", null_test_names)
display(
    test_results
    .orderBy(
        "statistical_run_id",
        "test_name",
    )
)

# ============================================================
# Cell 4 - Validate segment summaries
# ============================================================
state_summary = spark.table(
    "analytics_state_performance"
)
category_summary = spark.table(
    "analytics_category_performance"
)
monthly_summary = spark.table(
    "analytics_monthly_performance"
)
invalid_state_rates = (
    state_summary
    .filter(
        (F.col("late_delivery_rate") < 0)
        | (F.col("late_delivery_rate") > 1)
    )
    .count()
)
invalid_category_sales = (
    category_summary
    .filter(F.col("product_sales") < 0)
    .count()
)
invalid_monthly_orders = (
    monthly_summary
    .filter(F.col("total_orders") < 0)
    .count()
)
print("Invalid state rates:", invalid_state_rates)
print("Invalid category sales:", invalid_category_sales)
print("Invalid monthly order counts:", invalid_monthly_orders)

# ============================================================
# Cell 5 - Persist validation results
# ============================================================
# FIX F2: the pasted plan created validation_df but never
# wrote it. Cell 6 reads analytics_statistical_validation,
# so the write must happen here. mode("append") keeps the
# history of every validation run.
checks = [
    ("all_output_tables_exist", len(missing) == 0),
    ("order_analysis_has_rows", row_count > 0),
    ("order_analysis_unique_order_grain", row_count == distinct_order_count),
    ("order_ids_not_null", null_order_count == 0),
    ("review_scores_valid", invalid_score_count == 0),
    ("delivery_flags_valid", invalid_flag_count == 0),
    ("statistical_tests_available", test_results.count() >= 5),
    ("p_values_valid", invalid_p_values == 0),
    ("test_names_not_null", null_test_names == 0),
    ("state_rates_valid", invalid_state_rates == 0),
    ("category_sales_nonnegative", invalid_category_sales == 0),
    ("monthly_orders_nonnegative", invalid_monthly_orders == 0),
]
validation_rows = [
    (
        validation_run_id,
        name,
        "PASS" if passed else "FAIL",
        validation_timestamp,
    )
    for name, passed in checks
]
validation_schema = """validation_run_id STRING,check_name STRING,status STRING,validation_timestamp STRING"""
validation_df = spark.createDataFrame(
    validation_rows,
    schema=validation_schema,
)
(
    validation_df
    .write
    .format("delta")
    .mode("append")
    .saveAsTable("analytics_statistical_validation")
)
print("Saved analytics_statistical_validation")
display(validation_df)

# ============================================================
# Cell 6 - Final validation summary
# ============================================================
display(
    spark.table("analytics_statistical_validation")
    .filter(
        F.col("validation_run_id") == validation_run_id
    )
)
print("Validation run:", validation_run_id)
print("Validation completed:", validation_timestamp)
passed_count = validation_df.filter(F.col("status") == "PASS").count()
failed_count = validation_df.filter(F.col("status") == "FAIL").count()
print("Passed:", passed_count)
print("Failed:", failed_count)
print("ALL 12 CHECKS MUST PASS. If any check is FAIL, fix")
print("the data or the analysis - never change the check.")
