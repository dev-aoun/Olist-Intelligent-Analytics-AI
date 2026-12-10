# ============================================================
# PHASE 6 - SCHEMA AUDIT NOTEBOOK
# NB_Olist_Phase6_Schema_Audit
# ============================================================
# Purpose: prove the real Gold schema BEFORE writing any DAX.
# ChatGPT's Phase 6 plan assumes several column names that do
# NOT exist in the real Gold tables (see the review file).
# Run this notebook first. Paste the outputs back here.
#
# How to run:
#   1. New item -> Notebook, name it NB_Olist_Phase6_Schema_Audit
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste these cells, Run all
#   4. Paste the outputs back here, plus a screenshot of the
#      summary table in Cell 1.
# ============================================================

# ============================================================
# Cell 1 - Schema of all eight Gold tables
# ============================================================
from pyspark.sql import functions as F

GOLD_TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_orders",
    "fact_order_items",
    "fact_order_payments",
    "fact_order_reviews",
]

schema_results = []
for table_name in GOLD_TABLES:
    df = spark.table(table_name)
    print("\n" + "=" * 80)
    print(f"TABLE: {table_name}")
    print("=" * 80)
    df.printSchema()
    schema_results.append(
        (
            table_name,
            df.count(),
            len(df.columns),
            ", ".join(df.columns),
        )
    )

schema_df = spark.createDataFrame(
    schema_results,
    ["table_name", "row_count", "column_count", "columns"],
)
print("\n" + "=" * 80)
print("SUMMARY - all eight Gold tables")
print("=" * 80)
display(schema_df.orderBy("table_name"))

# ============================================================
# Cell 2 - Check the columns DAX really needs (real names)
# ============================================================
# These are the CORRECT column names from the real Gold build
# (Phase 5 modeling notebook, verified run 2026-12-04).
required_columns = {
    "dim_customer": [
        "customer_key",
        "customer_id",
        "customer_city",
        "customer_state",
    ],
    "dim_seller": [
        "seller_key",
        "seller_id",
        "seller_city",
        "seller_state",
    ],
    "dim_product": [
        "product_key",
        "product_id",
        "product_category_name",
        "product_category_name_english",
    ],
    "dim_date": [
        "date_key",
        "calendar_date",
        "year",
        "month",
    ],
    "fact_orders": [
        "order_id",
        "customer_key",
        "order_status",
        "purchase_date_key",
        "approval_date_key",
        "carrier_date_key",
        "delivery_date_key",
        "estimated_delivery_date_key",
        "order_item_value",
        "order_freight_value",
        "order_payment_value",
        "delivery_days",
        "estimated_days",
        "delay_days",
        "late_delivery_flag",
    ],
    "fact_order_items": [
        "order_id",
        "order_item_id",
        "customer_key",
        "product_key",
        "seller_key",
        "purchase_date_key",
        "shipping_limit_date_key",
        "price",
        "freight_value",
    ],
    "fact_order_payments": [
        "order_id",
        "payment_sequential",
        "customer_key",
        "purchase_date_key",
        "payment_type",
        "payment_installments",
        "payment_value",
    ],
    "fact_order_reviews": [
        "review_record_key",
        "order_id",
        "customer_key",
        "review_score",
        "review_comment_message",
        "review_creation_date_key",
        "review_answer_date_key",
    ],
}

print("=" * 80)
print("REQUIRED-COLUMN CHECK (real Gold names)")
print("=" * 80)
all_ok = True
for table_name, columns in required_columns.items():
    df = spark.table(table_name)
    missing = [c for c in columns if c not in df.columns]
    if missing:
        all_ok = False
        print(f"FAIL  {table_name}: missing {missing}")
    else:
        print(f"PASS  {table_name}: all {len(columns)} columns present")
print("-" * 80)
print("ALL REQUIRED COLUMNS PRESENT:", all_ok)

# ============================================================
# Cell 3 - Columns the ChatGPT plan assumed (proof they differ)
# ============================================================
# The plan's DAX uses these names. Most do NOT exist in Gold.
# This cell proves it, so nobody has to guess.
assumed_columns = {
    "fact_orders": [
        "item_value",
        "freight_value",
        "payment_value",
        "delivery_delay_days",
    ],
    "fact_order_items": [
        "item_quantity",
    ],
    "fact_order_reviews": [
        "review_count",
    ],
    "dim_date": [
        "month_number",
        "year_month",
    ],
}

print("=" * 80)
print("ASSUMED-NAME CHECK (names from the ChatGPT plan)")
print("=" * 80)
for table_name, columns in assumed_columns.items():
    df = spark.table(table_name)
    for column_name in columns:
        found = column_name in df.columns
        print(
            f"{'FOUND  ' if found else 'MISSING'}  "
            f"{table_name}[{column_name}]"
        )
print("-" * 80)
print("MISSING above means the plan's DAX must use the real")
print("name from Cell 2 instead. The corrected DAX file has")
print("all of these fixed already.")

# ============================================================
# Cell 4 - Value checks DAX depends on
# ============================================================
# 1. Exact order_status values (DAX filters on "delivered").
# 2. late_delivery_flag type + true/false/null counts
#    (DAX must use = TRUE(), never = 1).
# 3. Payment types, review score range, date range.
print("=" * 80)
print("VALUE CHECKS")
print("=" * 80)

orders = spark.table("fact_orders")
print("\nOrder status values:")
orders.groupBy("order_status").count().orderBy(
    F.desc("count")
).show(truncate=False)

print("\nlate_delivery_flag type:")
print(orders.schema["late_delivery_flag"].dataType)
print("\nlate_delivery_flag counts:")
orders.groupBy("late_delivery_flag").count().orderBy(
    "late_delivery_flag"
).show(truncate=False)

payments = spark.table("fact_order_payments")
print("\nPayment types:")
payments.groupBy("payment_type").count().orderBy(
    F.desc("count")
).show(truncate=False)

reviews = spark.table("fact_order_reviews")
print("\nReview score min / max / average:")
reviews.agg(
    F.min("review_score").alias("min_score"),
    F.max("review_score").alias("max_score"),
    F.round(F.avg("review_score"), 2).alias("avg_score"),
    F.count("*").alias("review_records"),
).show(truncate=False)

dates = spark.table("dim_date")
print("\nDate range (excluding the unknown-date row key 0):")
dates.filter(F.col("date_key") != 0).agg(
    F.min("calendar_date").alias("min_date"),
    F.max("calendar_date").alias("max_date"),
    F.count("*").alias("date_rows"),
).show(truncate=False)

# ============================================================
# Cell 5 - Totals to check the DAX cards against later
# ============================================================
# When the Power BI cards are built, these are the numbers
# they must match. If a card shows something else, the DAX
# or a relationship is wrong - not the data.
print("=" * 80)
print("CHECK VALUES FOR THE DAX CARDS")
print("=" * 80)

totals = orders.agg(
    F.count("*").alias("total_orders"),
    F.sum("order_item_value").alias("total_item_value_brl"),
    F.sum("order_freight_value").alias("total_freight_brl"),
    F.sum("order_payment_value").alias("total_payment_value_brl"),
    F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
    F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
)
totals.show(truncate=False)

delivered = orders.filter(F.col("order_status") == "delivered")
late = delivered.filter(F.col("late_delivery_flag") == True)
print("Delivered orders:", delivered.count())
print("Late delivered orders:", late.count())
print(
    "Late delivery rate:",
    round(late.count() / delivered.count() * 100, 2),
    "%  (expected about 8.11%)",
)

items = spark.table("fact_order_items")
print("Items sold (rows in fact_order_items):", items.count())
print("Payments total check:",
      payments.agg(F.sum("payment_value")).collect()[0][0])
print("AUDIT COMPLETE.")
