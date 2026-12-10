# ============================================================
# PHASE 5 - SESSION 5.1 - GOLD DESIGN CHECK (READ-ONLY)
# ============================================================
# What this notebook does:
#   It only READS the Silver tables. It changes nothing.
#   It checks the grain (one row = what?) and the join keys
#   for the Gold star schema, so the dims and facts in
#   Sessions 5.2-5.3 are built on real numbers, not guesses.
#
# Gold model (UPDATE 2026-12-04 - the full ChatGPT Phase 5 plan
# arrived and wins over this first design):
#   dim_customer, dim_seller, dim_product, dim_date
#   fact_orders, fact_order_items, fact_order_payments,
#   fact_order_reviews
# 8 tables, singular dim names. Reviews ARE a Gold fact now,
# keyed by silver_record_hash (review_record_key), because
# review_id is not unique. The checks in this notebook are
# still valid; only the table list changed.
#
# How to run:
#   1. New item -> Notebook, name it NB_Olist_Gold_Design_Check
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste these cells, then click Run all
#   4. Paste the outputs here - especially any FLAG lines
#      and the orphan counts - and we build the dims next.
# ============================================================

# ============================================================
# Cell 1 - Imports and expected Silver counts
# ============================================================
from pyspark.sql import functions as F

# Verified Silver counts from the Phase 4 run on 2026-12-03
# (run ID 58b1bf40, pipeline run 63b340d2, 9/9 PASS).
# These are a reference, not a rule: if a count is different,
# that is a FLAG to look at, not a failure.
EXPECTED_COUNTS = {
    "silver_customers": 99441,
    "silver_geolocation": 738332,
    "silver_order_items": 112650,
    "silver_order_payments": 103886,
    "silver_order_reviews": 99224,
    "silver_orders": 99441,
    "silver_products": 32951,
    "silver_sellers": 3095,
    "silver_category_translation": 71,
}

# ============================================================
# Cell 2 - Row counts: does Silver still match Phase 4?
# ============================================================
print("=" * 70)
print("SESSION 5.1 - SILVER ROW COUNTS (reference: Phase 4 run)")
print("=" * 70)
for table_name, expected in EXPECTED_COUNTS.items():
    actual = spark.table(table_name).count()
    status = "OK  " if actual == expected else "FLAG"
    print(f"{status}  {table_name:32s} actual={actual:>8,}  expected={expected:>8,}")

# ============================================================
# Cell 3 - Grain check: is each key really unique?
# ============================================================
# A dim needs one row per key. A fact needs one row per grain.
# If the distinct count is smaller than the row count, the key
# repeats and the grain is different from what we assumed.
print()
print("=" * 70)
print("GRAIN CHECK - distinct key count vs row count")
print("=" * 70)

def grain_check(table_name, key_columns, label):
    df = spark.table(table_name)
    rows = df.count()
    distinct = df.select(key_columns).distinct().count()
    status = "OK  " if distinct == rows else "FLAG"
    print(f"{status}  {label:45s} rows={rows:>8,}  distinct keys={distinct:>8,}")

grain_check("silver_customers", ["customer_id"], "dim_customers grain: customer_id")
grain_check("silver_orders", ["order_id"], "fact_orders grain: order_id")
grain_check("silver_sellers", ["seller_id"], "dim_sellers grain: seller_id")
grain_check("silver_products", ["product_id"], "dim_products grain: product_id")
grain_check("silver_order_items", ["order_id", "order_item_id"],
            "fact_order_items grain: order_id + order_item_id")
grain_check("silver_order_payments", ["order_id", "payment_sequential"],
            "payments grain: order_id + payment_sequential")
# Reviews ARE a Gold fact in the final plan: grain is the source
# review record, keyed by silver_record_hash (review_record_key).
# review_id repeats (1,603 rows share an id, Phase 4 warning),
# so no uniqueness check is expected to pass on review_id.
reviews = spark.table("silver_order_reviews")
print(f"INFO   silver_order_reviews rows={reviews.count():>8,}  "
      f"distinct review_id={reviews.select('review_id').distinct().count():>8,}  "
      f"distinct record hash={reviews.select('silver_record_hash').distinct().count():>8,}  "
      "(repeats expected on review_id - the fact key is the record hash)")

# ============================================================
# Cell 4 - Orphan check: do all join keys have a parent?
# ============================================================
# A fact row whose product, seller, customer or order is missing
# from its dim would vanish in an inner join. Count them first,
# so the build can use a LEFT join and keep every fact row.
print()
print("=" * 70)
print("ORPHAN CHECK - fact keys with no matching dim/order row")
print("=" * 70)

items = spark.table("silver_order_items")
orders = spark.table("silver_orders")
customers = spark.table("silver_customers")
products = spark.table("silver_products")
sellers = spark.table("silver_sellers")
payments = spark.table("silver_order_payments")

print("items with product_id not in silver_products:",
      items.join(products, "product_id", "left_anti").count())
print("items with seller_id not in silver_sellers:",
      items.join(sellers, "seller_id", "left_anti").count())
print("items with order_id not in silver_orders:",
      items.join(orders, "order_id", "left_anti").count())
print("orders with customer_id not in silver_customers:",
      orders.join(customers, "customer_id", "left_anti").count())
print("payments with order_id not in silver_orders:",
      payments.join(orders, "order_id", "left_anti").count())
print("reviews with order_id not in silver_orders:",
      reviews.join(orders, "order_id", "left_anti").count())

# ============================================================
# Cell 5 - Orders: dates, delivery and the late flag
# ============================================================
# fact_orders keeps every order (99,441), including undelivered
# ones. late_delivery_flag is null when a date is missing -
# undelivered orders are never called "on time".
print()
print("=" * 70)
print("ORDERS - dates and delivery (for fact_orders + dim_date)")
print("=" * 70)
order_dates = orders.agg(
    F.min("order_purchase_timestamp").alias("first_purchase"),
    F.max("order_purchase_timestamp").alias("last_purchase"),
).collect()[0]
print("first purchase:", order_dates["first_purchase"])
print("last purchase: ", order_dates["last_purchase"])
print("  -> dim_date must cover this full range, built from these")
print("     two dates at build time, not from a hard-coded year.")
print("orders by status:")
orders.groupBy("order_status").count().orderBy(F.desc("count")).show(truncate=False)
print("late_delivery_flag counts (true / false / null):")
orders.groupBy("late_delivery_flag").count().show(truncate=False)
print("orders with no delivered date (undelivered, stay in fact):",
      orders.filter(F.col("order_delivered_customer_date").isNull()).count())
print("orders with no payment row (left join, measures stay null):",
      orders.join(payments, "order_id", "left_anti").count())

# ============================================================
# Cell 6 - Money check: items total vs payments total
# ============================================================
# Rule for Session 5.3: NEVER join items and payments together
# and then sum. Aggregate each one per order FIRST, then join
# the two per-order totals on order_id. Joining first would
# multiply the money (one item x many payments, and reverse).
# This cell only measures how far apart the two totals are.
print()
print("=" * 70)
print("MONEY CHECK - per-order item total vs payment total")
print("=" * 70)
items_per_order = items.groupBy("order_id").agg(
    (F.sum("price") + F.sum("freight_value")).alias("items_total")
)
payments_per_order = payments.groupBy("order_id").agg(
    F.sum("payment_value").alias("payments_total")
)
money = items_per_order.join(payments_per_order, "order_id", "full_outer")
money = money.withColumn(
    "difference",
    F.col("items_total") - F.col("payments_total")
)
print("orders with both totals:        ",
      money.filter(F.col("items_total").isNotNull()
                   & F.col("payments_total").isNotNull()).count())
print("orders where totals differ by more than 0.01:",
      money.filter(F.abs(F.col("difference")) > 0.01).count())
print("(A small number of differences is normal - discounts and")
print(" fees exist. A large number means stop and look first.)")

# ============================================================
# Cell 7 - Products and categories (for dim_products)
# ============================================================
# 610 products have no category (Phase 4 warning). Their
# dim_products row uses category "unknown" - the cleaned value
# product_category_name_clean already holds that.
# 13 categories have no English translation (Phase 2 finding):
# their English category stays null in the dim, it is not guessed.
print()
print("=" * 70)
print("PRODUCTS - category coverage (for dim_products)")
print("=" * 70)
print("products with category 'unknown':",
      products.filter(F.col("product_category_name_clean") == "unknown").count(),
      "(expected 610 from Phase 4)")
translations = spark.table("silver_category_translation")
print("categories with no English translation:",
      translations.filter(F.col("product_category_name_english").isNull()).count(),
      "(expected 13 from Phase 2 - confirm from this run)")
print("distinct product categories:",
      products.select("product_category_name_clean").distinct().count())

# ============================================================
# Cell 8 - Summary: what Gold will build
# ============================================================
print()
print("=" * 70)
print("SESSION 5.1 SUMMARY - GOLD PLAN TO BUILD NEXT")
print("=" * 70)
print("dim_customer : one row per customer_id (from silver_customers)")
print("dim_seller   : one row per seller_id (from silver_sellers)")
print("dim_product  : one row per product_id, category in English")
print("               left-joined (from silver_products + translation)")
print("dim_date     : one row per calendar date, all 8 Silver date columns")
print("fact_orders  : one row per order_id, measures from per-order")
print("               item totals and per-order payment totals")
print("fact_order_items: one row per order_id + order_item_id,")
print("               price and freight_value as measures")
print("fact_order_payments: one row per order_id + payment_sequential")
print("fact_order_reviews: one row per distinct source review record,")
print("               keyed by silver_record_hash")
print("Silver tables are NOT changed. Gold reads Silver only.")
print("Paste the outputs above here and we start Session 5.2.")
