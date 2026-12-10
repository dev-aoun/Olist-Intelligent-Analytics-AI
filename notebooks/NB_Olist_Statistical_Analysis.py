# ============================================================
# PHASE 7 - STATISTICAL ANALYSIS NOTEBOOK
# NB_Olist_Statistical_Analysis
# ============================================================
# Statistical analysis and hypothesis testing on the Gold layer:
#   - Q1: Late vs on-time review scores (Welch t-test,
#         Mann-Whitney U)
#   - Q2: Delivery delay vs review score (Spearman correlation)
#   - Q3: Late delivery vs low review (chi-square test)
#   - Q4: Late-delivery rate across states (chi-square test)
#   - Effect sizes + Holm correction (alpha = 0.05, 5 tests)
#   - State, product-category and monthly performance summaries
#   - 5 charts saved to the Lakehouse Files area
#
# Output tables (analytical only - never overwrites dim_/fact_):
#   analytics_order_review_delivery
#   analytics_statistical_tests        (append - keeps history)
#   analytics_state_performance
#   analytics_category_performance
#   analytics_monthly_performance
#   analytics_statistical_run_log      (append - keeps history)
#
# FIXES vs the pasted ChatGPT plan (code was truncated/mangled):
#   F1. "delivery_delay_days" does NOT exist in fact_orders.
#       The real column is "delay_days". Fixed in Cells 4, 6, 7,
#       9, 10, 13, 19 and 25.
#   F2. "item_value" does NOT exist in fact_orders. The real
#       column is "order_item_value". Fixed in Cell 23.
#   F3. Cell 9 was cut off mid-line (on_time_scores never built).
#       Completed here, plus late/on-time delay arrays.
#   F4. Cell 11 was cut off at stats.t.ppf( - Cohen's d and the
#       95% confidence interval were used in Cell 16 but never
#       computed. Both are computed here.
#   F5. Cell 16 was cut off mid-list - Spearman and chi-square
#       entries were missing and results_pdf was never built.
#       All 5 test rows are built here, plus significance_level,
#       reject_null_hypothesis and statistical_run_id columns.
#   F6. Cell 18 now uses mode("append") so test history is kept.
#   F7. Cell 19 was cut off mid-expression. Completed here
#       (build only - the write happens in Cell 20).
#   F8. The corrected Cell 19 was missing its opening lines
#       (join + groupBy + agg). Completed here, with the write.
#   F9. Cell 22 was cut off before the write. Completed here.
#  F10. Cell 23 was cut off mid-aggregation. Completed here with
#       delivered_orders and late_delivery_rate added (the data
#       dictionary lists them for the monthly table).
#  F11. Cell 29 created log_df but never wrote it to
#       analytics_statistical_run_log. The write is added here.
#  F12. NEW from the recreated ChatGPT plan: Q4 chi-square test
#       (late-delivery rate across states). The old plan only
#       described states, it never tested them. Cell 6 now
#       joins dim_customer for customer_state, Cell 15 runs
#       the test, Holm now covers 5 tests.
#  F13. Monthly table now flags Sep-Oct 2018 as partial months
#       (is_partial_month) - the source data ends 17 Oct 2018.
#  F14. "customer_region" is NOT used in this notebook: it
#       exists only as a Power BI calculated column, not in
#       Gold dim_customer. The recreated plan wrongly required
#       it in its schema check - that check would fail.
#  F15. (2026-12-06, found by the real run): the dim_customer
#       join in Cell 20 was REMOVED. order_analysis already
#       carries customer_state (joined in Cell 6 for Q4), so
#       joining dim_customer again made customer_state
#       ambiguous and Spark failed with AMBIGUOUS_REFERENCE.
#       Cell 20 now groups order_analysis directly.
#
# How to run:
#   1. Fabric workspace Olist-Intelligent-Analytics-AI
#      -> New item -> Notebook, name it
#      NB_Olist_Statistical_Analysis
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste these cells one by one (Cell 1 first), Run all
#   4. CHECKPOINT: run Cells 1-8 first and send the outputs
#      back (eligible order count + Cell 7 quality output +
#      any errors) before running the hypothesis tests.
#   5. If Cell 1 fails on "scipy": run "%pip install scipy"
#      in a new cell, restart the session, then rerun Cell 1.
# ============================================================

# ============================================================
# Cell 1 - Imports and configuration
# ============================================================
from datetime import datetime, timezone
import uuid
import math
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from scipy import stats

ALPHA = 0.05
RANDOM_SEED = 42
STATISTICAL_RUN_ID = str(uuid.uuid4())
RUN_TIMESTAMP = datetime.now(timezone.utc).isoformat()

print("Olist Statistical Analysis")
print("Run ID:", STATISTICAL_RUN_ID)
print("Run timestamp:", RUN_TIMESTAMP)
print("Significance level:", ALPHA)

# ============================================================
# Cell 2 - Confirm the Gold input tables
# ============================================================
required_tables = [
    "fact_orders",
    "fact_order_reviews",
    "fact_order_items",
    "dim_customer",
    "dim_product",
    "dim_date",
]
available_tables = set(
    row.tableName
    for row in spark.sql("SHOW TABLES").collect()
)
missing_tables = [
    table
    for table in required_tables
    if table not in available_tables
]
if missing_tables:
    raise Exception(
        f"Missing Gold tables: {missing_tables}"
    )
print("All required Gold tables are available.")

# ============================================================
# Cell 3 - Read the source tables
# ============================================================
orders = spark.table("fact_orders")
reviews = spark.table("fact_order_reviews")
items = spark.table("fact_order_items")
customers = spark.table("dim_customer")
products = spark.table("dim_product")
dates = spark.table("dim_date")

print("Input row counts")
for name, df in [
    ("fact_orders", orders),
    ("fact_order_reviews", reviews),
    ("fact_order_items", items),
    ("dim_customer", customers),
    ("dim_product", products),
    ("dim_date", dates),
]:
    print(f"{name}: {df.count():,}")

# ============================================================
# Cell 4 - Schema checks
# ============================================================
# FIX F1: fact_orders has "delay_days", NOT "delivery_delay_days".
# FIX F14: "customer_region" is NOT checked here - it exists
# only as a Power BI calculated column, not in Gold.
required_order_columns = [
    "order_id",
    "customer_key",
    "order_status",
    "delay_days",
    "late_delivery_flag",
]
required_review_columns = [
    "order_id",
    "review_score",
]
required_item_columns = [
    "order_id",
    "product_key",
    "price",
    "freight_value",
]
required_customer_columns = [
    "customer_key",
    "customer_state",
]
required_product_columns = [
    "product_key",
    "product_category_name_english",
]
required_date_columns = [
    "date_key",
    "calendar_date",
]


def check_required_columns(df, required, table_name):
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise Exception(
            f"{table_name} missing columns: {missing}"
        )
    print(f"PASS: {table_name}")


check_required_columns(
    orders,
    required_order_columns,
    "fact_orders",
)
check_required_columns(
    reviews,
    required_review_columns,
    "fact_order_reviews",
)
check_required_columns(
    items,
    required_item_columns,
    "fact_order_items",
)
check_required_columns(
    customers,
    required_customer_columns,
    "dim_customer",
)
check_required_columns(
    products,
    required_product_columns,
    "dim_product",
)
check_required_columns(
    dates,
    required_date_columns,
    "dim_date",
)

# ============================================================
# Cell 5 - Build the order-level review dataset
# ============================================================
# IMPORTANT: fact_order_reviews has one row per retained review
# record, NOT one row per order. Joining it directly to
# fact_orders would duplicate orders. So first average the
# valid review scores per order (score must be 1-5).
valid_reviews = (
    reviews
    .withColumn(
        "review_score_numeric",
        F.col("review_score").cast("double")
    )
    .filter(
        F.col("review_score_numeric").between(1, 5)
    )
)
order_review_summary = (
    valid_reviews
    .groupBy("order_id")
    .agg(
        F.avg("review_score_numeric").alias(
            "average_review_score"
        ),
        F.count("*").alias(
            "review_record_count"
        ),
    )
)
print("Order-level review summary")
print("Rows:", order_review_summary.count())
display(order_review_summary.limit(10))

# ============================================================
# Cell 6 - Create the statistical analysis dataset
# ============================================================
# Only delivered orders with a known delivery outcome and at
# least one valid review. FIX F1: "delay_days", not
# "delivery_delay_days".
# FIX F12: dim_customer is joined here so the dataset carries
# customer_state (needed for the Q4 state test in Cell 15).
order_analysis = (
    orders
    .select(
        "order_id",
        "customer_key",
        "order_status",
        "delay_days",
        "late_delivery_flag",
    )
    .withColumn(
        "delay_days",
        F.col("delay_days").cast("double")
    )
    .withColumn(
        "late_delivery_flag",
        F.col("late_delivery_flag").cast("int")
    )
    .join(
        order_review_summary,
        on="order_id",
        how="inner",
    )
    .join(
        customers.select(
            "customer_key",
            "customer_state",
        ),
        on="customer_key",
        how="left",
    )
    .filter(
        F.lower(F.col("order_status")) == "delivered"
    )
    .filter(
        F.col("delay_days").isNotNull()
    )
    .filter(
        F.col("late_delivery_flag").isin(0, 1)
    )
    .filter(
        F.col("average_review_score").isNotNull()
    )
)

# ============================================================
# Cell 7 - Validate the analysis dataset
# ============================================================
analysis_quality = order_analysis.agg(
    F.count("*").alias("row_count"),
    F.countDistinct("order_id").alias("distinct_orders"),
    F.sum(
        F.when(F.col("delay_days").isNull(), 1)
        .otherwise(0)
    ).alias("null_delay_count"),
    F.sum(
        F.when(F.col("average_review_score").isNull(), 1)
        .otherwise(0)
    ).alias("null_review_count"),
    F.sum(
        F.when(~F.col("late_delivery_flag").isin(0, 1), 1)
        .otherwise(0)
    ).alias("invalid_late_flag_count"),
)
display(analysis_quality)
quality = analysis_quality.first()
if quality["row_count"] != quality["distinct_orders"]:
    raise Exception(
        "Order analysis contains duplicate order IDs."
    )
if quality["null_delay_count"] != 0:
    raise Exception("Null delivery delays found.")
if quality["null_review_count"] != 0:
    raise Exception("Null average review scores found.")
if quality["invalid_late_flag_count"] != 0:
    raise Exception("Invalid late-delivery flags found.")
print("PASS: Statistical analysis dataset quality checks.")

# ============================================================
# Cell 8 - Create the final analysis table
# ============================================================
# One row per eligible order. Low review = average score <= 2.
(
    order_analysis
    .withColumn(
        "is_low_review",
        F.when(
            F.col("average_review_score") <= 2,
            1
        ).otherwise(0)
    )
    .withColumn(
        "statistical_run_id",
        F.lit(STATISTICAL_RUN_ID)
    )
    .withColumn(
        "statistical_processed_at",
        F.current_timestamp()
    )
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("analytics_order_review_delivery")
)
print("Created analytics_order_review_delivery")

# ============================================================
# Cell 9 - Convert the analysis dataset to Pandas
# ============================================================
# The eligible order-level dataset is small enough for
# statistical testing on the Spark driver. Collect only the
# columns the tests need.
# FIX F3: the pasted plan was cut off mid-line here.
analysis_pdf = (
    order_analysis
    .select(
        "order_id",
        "customer_state",
        "delay_days",
        "late_delivery_flag",
        "average_review_score",
        "review_record_count",
    )
    .toPandas()
)
analysis_pdf = analysis_pdf.dropna(
    subset=[
        "delay_days",
        "late_delivery_flag",
        "average_review_score",
    ]
)
analysis_pdf["late_delivery_flag"] = (
    analysis_pdf["late_delivery_flag"].astype(int)
)
analysis_pdf["is_low_review"] = (
    analysis_pdf["average_review_score"] <= 2
).astype(int)
late_scores = analysis_pdf.loc[
    analysis_pdf["late_delivery_flag"] == 1,
    "average_review_score",
].to_numpy(dtype=float)
on_time_scores = analysis_pdf.loc[
    analysis_pdf["late_delivery_flag"] == 0,
    "average_review_score",
].to_numpy(dtype=float)
late_delays = analysis_pdf.loc[
    analysis_pdf["late_delivery_flag"] == 1,
    "delay_days",
].to_numpy(dtype=float)
on_time_delays = analysis_pdf.loc[
    analysis_pdf["late_delivery_flag"] == 0,
    "delay_days",
].to_numpy(dtype=float)
print("Eligible orders:", len(analysis_pdf))
print("Late orders:", len(late_scores))
print("On-time orders:", len(on_time_scores))

# ============================================================
# Cell 10 - Descriptive statistics
# ============================================================
# This table explains the DIRECTION of the results. A p-value
# alone does not say which group has the higher average score.
descriptive_results = (
    analysis_pdf
    .groupby("late_delivery_flag")
    .agg(
        order_count=("order_id", "nunique"),
        mean_review_score=("average_review_score", "mean"),
        median_review_score=("average_review_score", "median"),
        standard_deviation=("average_review_score", "std"),
        low_review_rate=("is_low_review", "mean"),
        mean_delivery_delay=("delay_days", "mean"),
        median_delivery_delay=("delay_days", "median"),
    )
    .reset_index()
)
descriptive_results["delivery_group"] = (
    descriptive_results["late_delivery_flag"]
    .map({
        0: "On-time",
        1: "Late",
    })
)
display(descriptive_results)

# ============================================================
# Cell 11 - Welch's t-test (Q1)
# ============================================================
# Hypothesis:
#   H0: Mean review scores are equal for late and on-time
#       delivered orders.
#   H1: Mean review scores differ between the two groups.
# Welch's t-test does not require equal group variances.
# FIX F4: the pasted plan was cut off at stats.t.ppf( - the
# 95% confidence interval and Cohen's d were used in Cell 17
# but never computed. Both are computed here.
welch_result = stats.ttest_ind(
    late_scores,
    on_time_scores,
    equal_var=False,
    alternative="two-sided",
)
late_mean = float(np.mean(late_scores))
on_time_mean = float(np.mean(on_time_scores))
mean_difference = late_mean - on_time_mean
late_variance = float(np.var(late_scores, ddof=1))
on_time_variance = float(np.var(on_time_scores, ddof=1))
late_n = len(late_scores)
on_time_n = len(on_time_scores)
standard_error = math.sqrt(
    late_variance / late_n
    + on_time_variance / on_time_n
)
welch_df_numerator = (
    late_variance / late_n
    + on_time_variance / on_time_n
) ** 2
welch_df_denominator = (
    (late_variance / late_n) ** 2 / (late_n - 1)
    + (on_time_variance / on_time_n) ** 2 / (on_time_n - 1)
)
welch_df = welch_df_numerator / welch_df_denominator
critical_value = stats.t.ppf(1 - ALPHA / 2, welch_df)
ci_lower = mean_difference - critical_value * standard_error
ci_upper = mean_difference + critical_value * standard_error
# Cohen's d (pooled standard deviation)
pooled_variance = (
    (late_n - 1) * late_variance
    + (on_time_n - 1) * on_time_variance
) / (late_n + on_time_n - 2)
pooled_std = math.sqrt(pooled_variance)
cohens_d = mean_difference / pooled_std
print("Welch t-statistic:", welch_result.statistic)
print("Degrees of freedom:", welch_df)
print("p-value:", welch_result.pvalue)
print("Late mean review score:", late_mean)
print("On-time mean review score:", on_time_mean)
print("Mean difference (late - on-time):", mean_difference)
print("95% CI for mean difference:", (ci_lower, ci_upper))
print("Cohen's d:", cohens_d)

# ============================================================
# Cell 12 - Mann-Whitney U test (Q1)
# ============================================================
# Review scores are discrete ordinal ratings (1-5). This
# non-parametric test compares the two score distributions
# without assuming they are normal.
mann_result = stats.mannwhitneyu(
    late_scores,
    on_time_scores,
    alternative="two-sided",
    method="asymptotic",
)
rank_biserial = (
    (2 * mann_result.statistic)
    / (late_n * on_time_n)
) - 1
print("Mann-Whitney U:", mann_result.statistic)
print("p-value:", mann_result.pvalue)
print("Rank-biserial correlation:", rank_biserial)
print("NOTE: the sign of the rank-biserial depends on the")
print("order of the groups passed to the test (late first).")

# ============================================================
# Cell 13 - Spearman correlation (Q2)
# ============================================================
# Hypothesis:
#   H0: No monotonic association between delivery delay and
#       average review score.
#   H1: A monotonic association exists.
# A negative correlation means greater delay tends to go with
# lower review scores. It does NOT prove delay caused it.
spearman_result = stats.spearmanr(
    analysis_pdf["delay_days"],
    analysis_pdf["average_review_score"],
    alternative="two-sided",
    nan_policy="omit",
)
print("Spearman correlation:", spearman_result.statistic)
print("p-value:", spearman_result.pvalue)

# ============================================================
# Cell 14 - Chi-square test (Q3)
# ============================================================
# Low review = average order-level review score of 2 or less.
# Hypothesis:
#   H0: Late-delivery status and low-review status are
#       independent.
#   H1: Late-delivery status and low-review status are
#       associated.
contingency = pd.crosstab(
    analysis_pdf["late_delivery_flag"],
    analysis_pdf["is_low_review"],
).reindex(
    index=[0, 1],
    columns=[0, 1],
    fill_value=0,
)
print("Contingency table")
display(contingency)
chi2_result = stats.chi2_contingency(
    contingency,
    correction=False,
)
chi2_statistic = chi2_result.statistic
chi2_pvalue = chi2_result.pvalue
degrees_freedom = chi2_result.dof
n_total = contingency.to_numpy().sum()
min_dimension = min(contingency.shape)
# Cramer's V = sqrt(chi2 / (n * (min(rows, cols) - 1)))
cramers_v = math.sqrt(
    chi2_statistic / (n_total * (min_dimension - 1))
) if n_total > 0 and min_dimension > 1 else 0.0
print("Chi-square statistic:", chi2_statistic)
print("Degrees of freedom:", degrees_freedom)
print("p-value:", chi2_pvalue)
print("Cramer's V:", cramers_v)
print("NOTE: if any cell has a very small expected count,")
print("note that limitation. Do not merge categories just")
print("to get a significant result.")

# ============================================================
# Cell 15 - Q4: state differences in late-delivery rate
# ============================================================
# NEW (from the recreated plan): the old plan only described
# states, it never tested them.
# Hypothesis:
#   H0: Late-delivery rate is the same in every state.
#   H1: Late-delivery rate differs across states.
# Only states with 100+ eligible orders are included - the
# same minimum-volume rule as the state performance table.
# A significant Q4 only says rates differ across states. It
# does NOT say why - logistics, volume and seller mix all
# play a part.
q4_pdf = analysis_pdf.dropna(
    subset=["customer_state", "late_delivery_flag"]
).copy()
state_order_counts = (
    q4_pdf.groupby("customer_state")["order_id"].count()
)
eligible_states = state_order_counts[
    state_order_counts >= 100
].index
q4_pdf = q4_pdf[
    q4_pdf["customer_state"].isin(eligible_states)
]
q4_table = pd.crosstab(
    q4_pdf["customer_state"],
    q4_pdf["late_delivery_flag"],
).reindex(
    columns=[0, 1],
    fill_value=0,
)
if q4_table.shape[0] < 2:
    raise ValueError(
        "Not enough states meet the minimum order threshold for Q4."
    )
chi_q4 = stats.chi2_contingency(
    q4_table.to_numpy(),
    correction=False,
)
chi_q4_statistic = chi_q4.statistic
chi_q4_pvalue = chi_q4.pvalue
q4_dof = chi_q4.dof
q4_n = int(q4_table.to_numpy().sum())
q4_min_dim = min(q4_table.shape)
q4_cramers_v = math.sqrt(
    chi_q4_statistic / (q4_n * (q4_min_dim - 1))
) if q4_n > 0 and q4_min_dim > 1 else 0.0
print("States included in Q4:", q4_table.shape[0])
print("Q4 orders:", q4_n)
print("Chi-square statistic:", chi_q4_statistic)
print("Degrees of freedom:", q4_dof)
print("p-value:", chi_q4_pvalue)
print("Cramer's V:", q4_cramers_v)

# ============================================================
# Cell 16 - Correct for multiple hypothesis tests
# ============================================================
# Holm's correction on the FIVE primary p-values (Q1 Welch,
# Q1 Mann-Whitney, Q2 Spearman, Q3 chi-square, Q4 chi-square).
# This lowers the risk of false positives when reading
# several tests together.
raw_p_values = {
    "welch_t_test": float(welch_result.pvalue),
    "mann_whitney_u": float(mann_result.pvalue),
    "spearman_correlation": float(spearman_result.pvalue),
    "chi_square_q3": float(chi2_pvalue),
    "chi_square_q4": float(chi_q4_pvalue),
}


def holm_adjust(p_values):
    names = list(p_values.keys())
    sorted_names = sorted(
        names,
        key=lambda name: p_values[name],
    )
    m = len(sorted_names)
    adjusted = {}
    running_max = 0.0
    for rank, name in enumerate(sorted_names):
        multiplier = m - rank
        candidate = min(
            1.0,
            p_values[name] * multiplier,
        )
        running_max = max(running_max, candidate)
        adjusted[name] = running_max
    return adjusted


adjusted_p_values = holm_adjust(raw_p_values)
for test_name in raw_p_values:
    print(
        test_name,
        "raw p =", raw_p_values[test_name],
        "Holm adjusted p =", adjusted_p_values[test_name],
        "significant =",
        adjusted_p_values[test_name] < ALPHA,
    )

# ============================================================
# Cell 17 - Build the statistical results table
# ============================================================
# FIX F5: the pasted plan was cut off mid-list - the Spearman
# and chi-square rows were missing and results_pdf was never
# built. All 5 rows are built here.
test_results = [
    {
        "test_name": "Welch independent t-test",
        "research_question": "Do mean review scores differ between late and on-time orders?",
        "null_hypothesis": "Mean review scores are equal.",
        "test_statistic": float(welch_result.statistic),
        "raw_p_value": raw_p_values["welch_t_test"],
        "adjusted_p_value": adjusted_p_values["welch_t_test"],
        "effect_size": float(cohens_d),
        "effect_size_name": "Cohen's d",
        "confidence_interval_lower": float(ci_lower),
        "confidence_interval_upper": float(ci_upper),
        "sample_size": int(late_n + on_time_n),
    },
    {
        "test_name": "Mann-Whitney U",
        "research_question": "Do review score distributions differ between late and on-time orders?",
        "null_hypothesis": "The two groups have the same score distribution.",
        "test_statistic": float(mann_result.statistic),
        "raw_p_value": raw_p_values["mann_whitney_u"],
        "adjusted_p_value": adjusted_p_values["mann_whitney_u"],
        "effect_size": float(rank_biserial),
        "effect_size_name": "Rank-biserial correlation",
        "confidence_interval_lower": None,
        "confidence_interval_upper": None,
        "sample_size": int(late_n + on_time_n),
    },
    {
        "test_name": "Spearman correlation",
        "research_question": "Is delivery delay associated with average review score?",
        "null_hypothesis": "There is no monotonic association.",
        "test_statistic": float(spearman_result.statistic),
        "raw_p_value": raw_p_values["spearman_correlation"],
        "adjusted_p_value": adjusted_p_values["spearman_correlation"],
        "effect_size": float(spearman_result.statistic),
        "effect_size_name": "Spearman rho",
        "confidence_interval_lower": None,
        "confidence_interval_upper": None,
        "sample_size": int(len(analysis_pdf)),
    },
    {
        "test_name": "Chi-square test (low review)",
        "research_question": "Is late-delivery status associated with low-review status?",
        "null_hypothesis": "Late-delivery status and low-review status are independent.",
        "test_statistic": float(chi2_statistic),
        "raw_p_value": float(chi2_pvalue),
        "adjusted_p_value": adjusted_p_values["chi_square_q3"],
        "effect_size": float(cramers_v),
        "effect_size_name": "Cramer's V",
        "confidence_interval_lower": None,
        "confidence_interval_upper": None,
        "sample_size": int(n_total),
    },
    {
        "test_name": "Chi-square test (states)",
        "research_question": "Do late-delivery rates differ across customer states?",
        "null_hypothesis": "Late-delivery rate is the same in every state.",
        "test_statistic": float(chi_q4_statistic),
        "raw_p_value": float(chi_q4_pvalue),
        "adjusted_p_value": adjusted_p_values["chi_square_q4"],
        "effect_size": float(q4_cramers_v),
        "effect_size_name": "Cramer's V",
        "confidence_interval_lower": None,
        "confidence_interval_upper": None,
        "sample_size": int(q4_n),
    },
]
results_pdf = pd.DataFrame(test_results)
results_pdf["significance_level"] = ALPHA
results_pdf["reject_null_hypothesis"] = (
    results_pdf["adjusted_p_value"] < ALPHA
)
results_pdf["statistical_run_id"] = STATISTICAL_RUN_ID
display(results_pdf)

# ============================================================
# Cell 18 - Save the hypothesis test results
# ============================================================
# FIX F6: mode("append") - this keeps the history of every
# run. The statistical_run_id column tells runs apart.
results_spark = spark.createDataFrame(results_pdf)
(
    results_spark
    .write
    .format("delta")
    .mode("append")
    .saveAsTable("analytics_statistical_tests")
)
print("Saved analytics_statistical_tests")

# ============================================================
# Cell 19 - State-level performance
# ============================================================
# Delivered orders only. Minimum-volume filter (100 orders)
# is for PRESENTATION only - it does not change the data.
# FIX F7: completed here (build only - the write is Cell 20).
# FIX F1: "delay_days", not "delivery_delay_days".
state_orders = (
    orders
    .filter(
        F.lower(F.col("order_status")) == "delivered"
    )
    .filter(
        F.col("late_delivery_flag").cast("int").isin(0, 1)
    )
    .join(
        customers.select(
            "customer_key",
            "customer_state",
        ),
        on="customer_key",
        how="left",
    )
)
state_performance = (
    state_orders
    .groupBy("customer_state")
    .agg(
        F.countDistinct("order_id").alias("delivered_orders"),
        F.sum(
            F.when(
                F.col("late_delivery_flag").cast("int") == 1,
                1,
            ).otherwise(0)
        ).alias("late_orders"),
        F.avg(
            F.col("delay_days").cast("double")
        ).alias("average_delivery_delay_days"),
    )
    .withColumn(
        "late_delivery_rate",
        F.col("late_orders") / F.col("delivered_orders"),
    )
    .withColumn(
        "statistical_run_id",
        F.lit(STATISTICAL_RUN_ID),
    )
    .withColumn(
        "statistical_processed_at",
        F.current_timestamp(),
    )
)

# ============================================================
# Cell 20 - Add state-level review performance
# ============================================================
# FIX F8: the pasted "corrected" cell was missing its opening
# lines (join + groupBy + agg). Completed here, with the write.
# FIX F15 (2026-12-06): the dim_customer join was REMOVED.
# order_analysis already carries customer_state (joined in
# Cell 6 for Q4), so joining dim_customer again made
# customer_state ambiguous and Spark failed with
# AMBIGUOUS_REFERENCE. Grouping directly is enough.
# is_low_review is derived here from average_review_score,
# because the in-memory order_analysis DataFrame does not
# carry the flag (it was only added to the saved table).
# Do NOT say one state is "worse" just because its late rate
# is higher - volume, logistics coverage and seller mix all
# play a part. This is descriptive, not causal.
state_reviews = (
    order_analysis
    .groupBy("customer_state")
    .agg(
        F.countDistinct("order_id").alias(
            "reviewed_delivered_orders"
        ),
        F.avg("average_review_score").alias(
            "average_review_score"
        ),
        F.avg(
            F.when(
                F.col("average_review_score") <= 2,
                1.0,
            ).otherwise(0.0)
        ).alias("low_review_rate"),
    )
)
state_performance = (
    state_performance
    .join(
        state_reviews,
        on="customer_state",
        how="left",
    )
)
(
    state_performance
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("analytics_state_performance")
)
display(
    state_performance
    .filter(F.col("delivered_orders") >= 100)
    .orderBy(F.desc("late_delivery_rate"))
)

# ============================================================
# Cell 21 - Detect the category column
# ============================================================
# Gold has product_category_name_english (first candidate).
# Never guess - the code checks the real schema.
category_candidates = [
    "product_category_name_english",
    "product_category_name_translated",
    "product_category_english",
    "product_category_name_clean",
    "product_category_name",
]
category_column = next(
    (
        column
        for column in category_candidates
        if column in products.columns
    ),
    None,
)
if category_column is None:
    raise Exception(
        "No recognized product category column found. "
        f"Available columns: {products.columns}"
    )
print("Using category column:", category_column)

# ============================================================
# Cell 22 - Build category performance
# ============================================================
# FIX F9: the pasted plan was cut off before the write.
# Product sales = sum of item prices (NOT payment value,
# NOT profit - we have no verified cost/margin data).
product_lookup = products.select(
    "product_key",
    F.coalesce(
        F.col(category_column).cast("string"),
        F.lit("Unknown"),
    ).alias("product_category"),
)
category_performance = (
    items
    .join(
        product_lookup,
        on="product_key",
        how="left",
    )
    .groupBy("product_category")
    .agg(
        F.count("*").alias("items_sold"),
        F.countDistinct("order_id").alias("orders"),
        F.sum(
            F.col("price").cast("double")
        ).alias("product_sales"),
        F.sum(
            F.col("freight_value").cast("double")
        ).alias("freight_value"),
    )
    .withColumn(
        "average_item_price",
        F.when(
            F.col("items_sold") > 0,
            F.col("product_sales") / F.col("items_sold"),
        )
    )
    .withColumn(
        "statistical_run_id",
        F.lit(STATISTICAL_RUN_ID),
    )
    .withColumn(
        "statistical_processed_at",
        F.current_timestamp(),
    )
)
(
    category_performance
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("analytics_category_performance")
)
display(
    category_performance
    .orderBy(F.desc("product_sales"))
    .limit(15)
)

# ============================================================
# Cell 23 - Monthly performance
# ============================================================
# FIX F2: "order_item_value", not "item_value".
# FIX F10: the pasted plan was cut off mid-aggregation.
# delivered_orders and late_delivery_rate are added here
# (the data dictionary lists them for this table).
# FIX F13: is_partial_month flags Sep-Oct 2018 (data ends
# 17 Oct 2018) so nobody reads them as complete months.
# Based on PURCHASE date. Some months may be absent - do not
# read it as a complete calendar series.
monthly_orders = (
    orders
    .join(
        dates.select(
            F.col("date_key").alias("calendar_date_key"),
            F.col("calendar_date"),
        ),
        orders["purchase_date_key"] == F.col("calendar_date_key"),
        "left",
    )
    .withColumn(
        "purchase_month",
        F.date_format(
            F.to_date("calendar_date"),
            "yyyy-MM",
        ),
    )
)
monthly_performance = (
    monthly_orders
    .groupBy("purchase_month")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum(
            F.col("order_item_value").cast("double")
        ).alias("total_item_sales"),
        F.sum(
            F.when(
                (F.lower(F.col("order_status")) == "delivered")
                & (F.col("late_delivery_flag").cast("int") == 1),
                1,
            ).otherwise(0)
        ).alias("late_delivered_orders"),
        F.sum(
            F.when(
                F.lower(F.col("order_status")) == "delivered",
                1,
            ).otherwise(0)
        ).alias("delivered_orders"),
    )
    .withColumn(
        "late_delivery_rate",
        F.when(
            F.col("delivered_orders") > 0,
            F.col("late_delivered_orders")
            / F.col("delivered_orders"),
        )
    )
    .withColumn(
        "is_partial_month",
        F.when(
            F.col("purchase_month").isin("2018-09", "2018-10"),
            F.lit(1),
        ).otherwise(F.lit(0))
    )
    .withColumn(
        "statistical_run_id",
        F.lit(STATISTICAL_RUN_ID),
    )
    .withColumn(
        "statistical_processed_at",
        F.current_timestamp(),
    )
)
(
    monthly_performance
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("analytics_monthly_performance")
)
display(monthly_performance.orderBy("purchase_month"))

# ============================================================
# Cell 24 - Chart: review scores by delivery group
# ============================================================
import matplotlib.pyplot as plt

plot_data = (
    analysis_pdf
    .assign(
        delivery_group=lambda x: x["late_delivery_flag"].map({
            0: "On-time",
            1: "Late",
        })
    )
)
plt.figure(figsize=(8, 5))
plot_data.boxplot(
    column="average_review_score",
    by="delivery_group",
)
plt.title("Average Review Score by Delivery Outcome")
plt.suptitle("")
plt.xlabel("Delivery Group")
plt.ylabel("Average Order-Level Review Score")
plt.tight_layout()
plt.savefig(
    "/lakehouse/default/Files/phase_7_review_score_by_delivery.png",
    dpi=150,
    bbox_inches="tight",
)
plt.show()

# ============================================================
# Cell 25 - Chart: delivery delay vs review score
# ============================================================
# FIX F1: "delay_days", not "delivery_delay_days".
plt.figure(figsize=(9, 5))
plt.scatter(
    analysis_pdf["delay_days"],
    analysis_pdf["average_review_score"],
    alpha=0.15,
)
plt.title("Delivery Delay vs Average Review Score")
plt.xlabel("Delivery Delay (Days)")
plt.ylabel("Average Order-Level Review Score")
plt.tight_layout()
plt.savefig(
    "/lakehouse/default/Files/phase_7_delay_vs_review.png",
    dpi=150,
    bbox_inches="tight",
)
plt.show()

# ============================================================
# Cell 26 - Chart: state-level late-delivery performance
# ============================================================
state_pdf = (
    state_performance
    .filter(F.col("delivered_orders") >= 100)
    .orderBy(F.desc("late_delivery_rate"))
    .toPandas()
)
top_states = state_pdf.head(15)
plt.figure(figsize=(10, 6))
plt.barh(
    top_states["customer_state"].astype(str),
    top_states["late_delivery_rate"] * 100,
)
plt.gca().invert_yaxis()
plt.title("States with Highest Late-Delivery Rates")
plt.xlabel("Late Delivery Rate (%)")
plt.ylabel("Customer State")
plt.tight_layout()
plt.savefig(
    "/lakehouse/default/Files/phase_7_state_late_delivery.png",
    dpi=150,
    bbox_inches="tight",
)
plt.show()

# ============================================================
# Cell 27 - Chart: product category sales
# ============================================================
category_pdf = (
    category_performance
    .orderBy(F.desc("product_sales"))
    .limit(15)
    .toPandas()
)
plt.figure(figsize=(11, 7))
plt.barh(
    category_pdf["product_category"].astype(str),
    category_pdf["product_sales"],
)
plt.gca().invert_yaxis()
plt.title("Top Product Categories by Item Sales")
plt.xlabel("Item Sales (Source Currency)")
plt.ylabel("Product Category")
plt.tight_layout()
plt.savefig(
    "/lakehouse/default/Files/phase_7_top_categories.png",
    dpi=150,
    bbox_inches="tight",
)
plt.show()

# ============================================================
# Cell 28 - Chart: monthly sales trend
# ============================================================
monthly_pdf = (
    monthly_performance
    .orderBy("purchase_month")
    .toPandas()
)
plt.figure(figsize=(12, 5))
plt.plot(
    monthly_pdf["purchase_month"],
    monthly_pdf["total_item_sales"],
    marker="o",
)
plt.title("Monthly Item Sales")
plt.xlabel("Purchase Month")
plt.ylabel("Item Sales (Source Currency)")
plt.xticks(rotation=60)
plt.tight_layout()
plt.savefig(
    "/lakehouse/default/Files/phase_7_monthly_sales.png",
    dpi=150,
    bbox_inches="tight",
)
plt.show()

# ============================================================
# Cell 29 - Write the statistical run log
# ============================================================
# FIX F11: the pasted plan created log_df but never wrote it.
# mode("append") keeps the history of every run.
output_tables = [
    "analytics_order_review_delivery",
    "analytics_statistical_tests",
    "analytics_state_performance",
    "analytics_category_performance",
    "analytics_monthly_performance",
]
log_rows = []
for table_name in output_tables:
    row_count = spark.table(table_name).count()
    column_count = len(spark.table(table_name).columns)
    log_rows.append({
        "statistical_run_id": STATISTICAL_RUN_ID,
        "table_name": table_name,
        "row_count": int(row_count),
        "column_count": int(column_count),
        "run_timestamp": RUN_TIMESTAMP,
        "run_status": "SUCCESS",
    })
log_schema = T.StructType([
    T.StructField("statistical_run_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_count", T.IntegerType(), False),
    T.StructField("run_timestamp", T.StringType(), False),
    T.StructField("run_status", T.StringType(), False),
])
log_df = spark.createDataFrame(
    log_rows,
    schema=log_schema,
)
(
    log_df
    .write
    .format("delta")
    .mode("append")
    .saveAsTable("analytics_statistical_run_log")
)
print("Saved analytics_statistical_run_log")
display(log_df)

# ============================================================
# Cell 30 - Final main notebook summary
# ============================================================
# FIX F16 (2026-12-06, found by the real run): the summary
# loop used row["reject_null_hypothesis"], but that key only
# exists in the results DataFrame, not in the test_results
# dicts. The dicts carry "adjusted_p_value", so the decision
# is now made from that (adjusted p < ALPHA = significant).
print("=" * 70)
print("PHASE 7 STATISTICAL ANALYSIS SUMMARY")
print("=" * 70)
print("Statistical run ID:", STATISTICAL_RUN_ID)
print("Eligible order count:", len(analysis_pdf))
print("Late orders:", late_n)
print("On-time orders:", on_time_n)
print("\nHypothesis test results:")
for row in test_results:
    conclusion = (
        "Statistically significant after Holm correction"
        if row["adjusted_p_value"] < ALPHA
        else "Not statistically significant after Holm correction"
    )
    print(
        f"{row['test_name']}: "
        f"adjusted p={row['adjusted_p_value']:.6g} | "
        f"{conclusion}"
    )
print("\nCreated output tables:")
for table_name in output_tables:
    print(table_name)
print("\nPHASE 7 MAIN ANALYSIS COMPLETED")
