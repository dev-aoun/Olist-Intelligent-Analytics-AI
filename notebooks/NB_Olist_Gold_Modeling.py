# ============================================================
# PHASE 5 - GOLD MODELING NOTEBOOK
# NB_Olist_Gold_Modeling
# ============================================================
# Builds 4 dimensions + 4 fact tables from Silver:
#   dim_customer, dim_seller, dim_product, dim_date
#   fact_orders, fact_order_items, fact_order_payments,
#   fact_order_reviews
# Plus audit tables: gold_modeling_log, gold_validation_results.
#
# FIXES vs the pasted ChatGPT plan (code was truncated mid-cell):
#   F1. Cell 11 asserted "delivery_delay_days" - that column does
#       NOT exist in Silver. Fixed here.
#   F5 (2026-12-04, proven by the real run): Silver has NEITHER
#       "delay_days" NOR "estimated_days" - only "delivery_days"
#       and "late_delivery_flag". The Silver data dictionary
#       wrongly listed all three derived columns; it is corrected
#       now. Gold derives estimated_days / delay_days from the
#       timestamps in Cell 11 instead of re-running Silver.
#   F2. All truncated cells completed: Cell 2 (table list),
#       Cell 4 (helpers incl. check_unique_key, add_gold_metadata,
#       save_gold_table, add_gold_check), Cell 5-8 (dim selects,
#       date range build), Cells 11-14 (fact selects), Cells 15-19
#       (validation, log, summary).
#   F3. review_record_key = silver_record_hash (MD5 of the data
#       columns). review_id is NOT unique, so it cannot be the
#       fact key. Grain check in Cell 15 / validation notebook
#       confirms the record key is unique.
#   F4. add_gold_check is defined in Cell 4 (helpers) so Cells 15,
#       16 and 18 can all record checks into one list.
#
# How to run:
#   1. New item -> Notebook, name it NB_Olist_Gold_Modeling
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste these cells (Cell 1 is the Parameter cell), Run all
#   4. Paste the outputs back here.
# ============================================================

# ============================================================
# Cell 1 - Parameters
# ============================================================
# Mark this as the notebook's Parameter cell.
load_mode = "full"
gold_run_id = ""
# Gold currently uses full rebuilds.
# Do not use incremental mode in this phase.

# ============================================================
# Cell 2 - Imports and configuration
# ============================================================
from datetime import datetime, timezone, timedelta
import uuid
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

if load_mode.lower() != "full":
    raise ValueError(
        "Only full Gold rebuilds are supported in Phase 5."
    )

if not gold_run_id:
    gold_run_id = str(uuid.uuid4())

GOLD_RUN_TIMESTAMP = datetime.now(timezone.utc).replace(tzinfo=None)
print("Gold Run ID:", gold_run_id)
print("Run Timestamp:", GOLD_RUN_TIMESTAMP)

# ============================================================
# INPUT TABLES
# ============================================================
SILVER_TABLES = [
    "silver_customers",
    "silver_geolocation",
    "silver_order_items",
    "silver_order_payments",
    "silver_order_reviews",
    "silver_orders",
    "silver_products",
    "silver_sellers",
    "silver_category_translation",
]

# ============================================================
# Cell 3 - Read Silver tables
# ============================================================
customers = spark.table("silver_customers")
geolocation = spark.table("silver_geolocation")
order_items = spark.table("silver_order_items")
order_payments = spark.table("silver_order_payments")
order_reviews = spark.table("silver_order_reviews")
orders = spark.table("silver_orders")
products = spark.table("silver_products")
sellers = spark.table("silver_sellers")
category_translation = spark.table(
    "silver_category_translation")

print("Silver tables loaded successfully.")
for table_name in SILVER_TABLES:
    print(
        table_name,
        "=>",
        spark.table(table_name).count(),
        "rows"
    )

# ============================================================
# Cell 4 - Helper functions
# ============================================================
def assert_columns(df, required_columns, table_name):
    missing = [
        column_name
        for column_name in required_columns
        if column_name not in df.columns
    ]
    if missing:
        raise ValueError(
            f"{table_name} missing columns: {missing}"
        )

def check_unique_key(df, key_columns, table_name):
    """Stop the build if a key is not unique. A duplicate key
    means the grain is wrong - investigate, do not ignore it."""
    if isinstance(key_columns, str):
        key_columns = [key_columns]
    rows = df.count()
    distinct = df.select(key_columns).distinct().count()
    if distinct != rows:
        raise ValueError(
            f"{table_name}: key {key_columns} is not unique "
            f"(rows={rows}, distinct={distinct})"
        )
    print(f"{table_name}: key {key_columns} unique ({rows:,} rows)")

def create_surrogate_key(df, natural_key, surrogate_key):
    """
    Create a deterministic 64-bit hash key.
    A uniqueness check will be performed after creation.
    xxhash64 is deterministic, not a guarantee of collision-free
    identity - that is why we test uniqueness and stop on failure.
    """
    return df.withColumn(
        surrogate_key,
        F.when(
            F.col(natural_key).isNotNull(),
            F.xxhash64(F.col(natural_key).cast("string"))
        ).otherwise(F.lit(None).cast("long"))
    )

def add_gold_metadata(df):
    """Add the run id and timestamp to every Gold table."""
    return (df
        .withColumn("gold_run_id", F.lit(gold_run_id))
        .withColumn("gold_processed_at",
                    F.lit(GOLD_RUN_TIMESTAMP).cast("timestamp")))

def save_gold_table(df, table_name):
    df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(table_name)
    print(f"{table_name}: saved, {df.count():,} rows, "
          f"{len(df.columns)} columns")

# Gold quality checks collected across Cells 15, 16 and 18.
# Each row: (gold_run_id, table_name, check_name, issue_count,
#            status, details, checked_at)
gold_quality_rows = []

def add_gold_check(table_name, check_name, issue_count, details=""):
    issue_count = int(issue_count)
    status = "PASS" if issue_count == 0 else "FAIL"
    gold_quality_rows.append((
        gold_run_id,
        table_name,
        check_name,
        issue_count,
        status,
        str(details)[:2000],
        GOLD_RUN_TIMESTAMP,
    ))
    print(f"{status}  {table_name} | {check_name} | "
          f"issues: {issue_count} {details}")

# ============================================================
# Cell 5 - Dimension 1: Customer
# ============================================================
assert_columns(
    customers,
    [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ],
    "silver_customers")

# Why both customer IDs?
#   customer_id identifies the customer record used by an order.
#   customer_unique_id identifies the same underlying customer
#   across multiple customer records. This matters when we
#   analyse repeat purchasing.
dim_customer = (
    customers
    .select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )
    .dropDuplicates(["customer_id"])
    .filter(F.col("customer_id").isNotNull()))

dim_customer = create_surrogate_key(
    dim_customer,
    "customer_id",
    "customer_key")

dim_customer = dim_customer.select(
    "customer_key",
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state")

check_unique_key(dim_customer, "customer_key", "dim_customer")
dim_customer = add_gold_metadata(dim_customer)
save_gold_table(dim_customer, "dim_customer")

# ============================================================
# Cell 6 - Dimension 2: Seller
# ============================================================
assert_columns(
    sellers,
    [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    ],
    "silver_sellers")

dim_seller = (
    sellers
    .select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )
    .dropDuplicates(["seller_id"])
    .filter(F.col("seller_id").isNotNull()))

dim_seller = create_surrogate_key(
    dim_seller,
    "seller_id",
    "seller_key")

dim_seller = dim_seller.select(
    "seller_key",
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state")

check_unique_key(dim_seller, "seller_key", "dim_seller")
dim_seller = add_gold_metadata(dim_seller)
save_gold_table(dim_seller, "dim_seller")

# ============================================================
# Cell 7 - Dimension 3: Product
# ============================================================
# Join the category translation table so the Gold model contains
# the English category name. This preserves the original
# Portuguese category, keeps the standardized category field and
# adds its English translation when available. Missing
# translations stay null - they are never guessed.
assert_columns(
    products,
    [
        "product_id",
        "product_category_name",
        "product_category_name_clean",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ],
    "silver_products")

assert_columns(
    category_translation,
    [
        "product_category_name",
        "product_category_name_english"
    ],
    "silver_category_translation")

# The translation table should have one row per source category.
check_unique_key(
    category_translation,
    "product_category_name",
    "silver_category_translation")

translation_lookup = (
    category_translation
    .select(
        "product_category_name",
        "product_category_name_english"
    )
    .dropDuplicates(["product_category_name"]))

dim_product = (
    products
    .join(
        translation_lookup,
        on="product_category_name",
        how="left"
    ))

dim_product = create_surrogate_key(
    dim_product,
    "product_id",
    "product_key")

dim_product = dim_product.select(
    "product_key",
    "product_id",
    "product_category_name",
    "product_category_name_clean",
    "product_category_name_english",
    "product_name_lenght",
    "product_description_lenght",
    "product_photos_qty",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm")

check_unique_key(dim_product, "product_key", "dim_product")
dim_product = add_gold_metadata(dim_product)
save_gold_table(dim_product, "dim_product")

# ============================================================
# Cell 8 - Dimension 4: Date
# ============================================================
# The date dimension supports purchase, approval, carrier
# handover, customer delivery, estimated delivery, shipping
# limit, review creation and review answer dates.
# Calendar range comes from the real dates in the source data,
# not from a hard-coded year.
date_sources = [
    (orders, "order_purchase_timestamp"),
    (orders, "order_approved_at"),
    (orders, "order_delivered_carrier_date"),
    (orders, "order_delivered_customer_date"),
    (orders, "order_estimated_delivery_date"),
    (order_items, "shipping_limit_date"),
    (order_reviews, "review_creation_date"),
    (order_reviews, "review_answer_timestamp")]

date_frames = []
for source_df, column_name in date_sources:
    if column_name in source_df.columns:
        date_frames.append(
            source_df
            .select(
                F.to_date(
                    F.col(column_name)
                ).alias("calendar_date")
            )
            .filter(F.col("calendar_date").isNotNull())
        )

if not date_frames:
    raise ValueError("No valid dates found for dim_date.")

all_dates = date_frames[0]
for frame in date_frames[1:]:
    all_dates = all_dates.union(frame)

bounds = all_dates.agg(
    F.min("calendar_date").alias("min_date"),
    F.max("calendar_date").alias("max_date")
).collect()[0]
min_date = bounds["min_date"]
max_date = bounds["max_date"]
print("dim_date range:", min_date, "to", max_date)

num_days = (max_date - min_date).days + 1
date_list = [
    (min_date + timedelta(days=i),)
    for i in range(num_days)
]
dim_date = spark.createDataFrame(date_list, ["calendar_date"])

dim_date = (
    dim_date
    .withColumn(
        "date_key",
        F.date_format("calendar_date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("calendar_date"))
    .withColumn("month", F.month("calendar_date"))
    .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
    .withColumn("day", F.dayofmonth("calendar_date"))
    .withColumn("quarter", F.quarter("calendar_date"))
    .withColumn("day_of_week", F.dayofweek("calendar_date"))
    .withColumn("day_name", F.date_format("calendar_date", "EEEE"))
    .withColumn("is_weekend",
                F.dayofweek("calendar_date").isin(1, 7))
    .select(
        "date_key",
        "calendar_date",
        "year",
        "month",
        "month_name",
        "day",
        "quarter",
        "day_of_week",
        "day_name",
        "is_weekend")
)

# The date key 0 is reserved for unknown or unavailable dates.
# It prevents missing dates from breaking relationships.
unknown_row = spark.createDataFrame(
    [(0, None, None, None, None, None, None, None, None, None)],
    dim_date.schema)
dim_date = dim_date.union(unknown_row)

check_unique_key(dim_date, "date_key", "dim_date")
dim_date = add_gold_metadata(dim_date)
save_gold_table(dim_date, "dim_date")

# ============================================================
# Cell 9 - Prepare reusable aggregates
# ============================================================
# IMPORTANT RULE: never join raw order items and raw payments
# directly and then sum. That multiplies rows and inflates
# revenue or payment totals. Aggregate each source per order
# FIRST, then join the two per-order totals on order_id.
# Item measures at order grain.
order_item_agg = (
    order_items
    .groupBy("order_id")
    .agg(
        F.count("*").alias("order_item_count"),
        F.sum("price").alias("order_item_value"),
        F.sum("freight_value").alias("order_freight_value")
    ))

# Payment measures at order grain.
order_payment_agg = (
    order_payments
    .groupBy("order_id")
    .agg(
        F.count("*").alias("payment_record_count"),
        F.sum("payment_value").alias("order_payment_value")
    ))

# Cast aggregate monetary fields to consistent decimal types.
order_item_agg = (
    order_item_agg
    .withColumn(
        "order_item_value",
        F.col("order_item_value").cast(T.DecimalType(18, 2))
    )
    .withColumn(
        "order_freight_value",
        F.col("order_freight_value").cast(T.DecimalType(18, 2))
    ))

order_payment_agg = (
    order_payment_agg
    .withColumn(
        "order_payment_value",
        F.col("order_payment_value").cast(T.DecimalType(18, 2))
    ))

print("orders with items:", order_item_agg.count())
print("orders with payments:", order_payment_agg.count())

# ============================================================
# Cell 10 - Create date-key helper
# ============================================================
def add_date_key(df, timestamp_column, key_column):
    return df.withColumn(
        key_column,
        F.coalesce(
            F.date_format(
                F.to_date(F.col(timestamp_column)),
                "yyyyMMdd"
            ).cast("int"),
            F.lit(0)
        )
    )

# ============================================================
# Cell 11 - Fact 1: Orders
# ============================================================
# Grain: One row per order_id.
# Includes order-level measures from the separately aggregated
# item and payment tables.
# FIX F5 (2026-12-04): the real Silver table has delivery_days
# and late_delivery_flag, but NOT estimated_days / delay_days.
# They are derived below from the timestamps instead.
assert_columns(
    orders,
    [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "delivery_days",
        "late_delivery_flag"
    ],
    "silver_orders")

customer_lookup = dim_customer.select(
    "customer_id",
    "customer_key")

fact_orders = (
    orders
    .join(
        customer_lookup,
        on="customer_id",
        how="left"
    )
    .join(
        order_item_agg,
        on="order_id",
        how="left"
    )
    .join(
        order_payment_agg,
        on="order_id",
        how="left"
    ))

# Derive the two columns Silver does not have, from timestamps.
# datediff returns null when a date is null, so undelivered
# orders stay null - as designed.
fact_orders = fact_orders.withColumn(
    "estimated_days",
    F.datediff(
        F.col("order_estimated_delivery_date"),
        F.col("order_purchase_timestamp")))
fact_orders = fact_orders.withColumn(
    "delay_days",
    F.datediff(
        F.col("order_delivered_customer_date"),
        F.col("order_estimated_delivery_date")))

fact_orders = add_date_key(
    fact_orders,
    "order_purchase_timestamp",
    "purchase_date_key")
fact_orders = add_date_key(
    fact_orders,
    "order_approved_at",
    "approval_date_key")
fact_orders = add_date_key(
    fact_orders,
    "order_delivered_carrier_date",
    "carrier_date_key")
fact_orders = add_date_key(
    fact_orders,
    "order_delivered_customer_date",
    "delivery_date_key")
fact_orders = add_date_key(
    fact_orders,
    "order_estimated_delivery_date",
    "estimated_delivery_date_key")

# Important interpretation: order_item_value is the sum of item
# prices. order_freight_value is the sum of freight charges.
# order_payment_value is the sum of payment records. We do not
# assume these amounts must always match exactly.
fact_orders = fact_orders.select(
    "order_id",
    "customer_key",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "purchase_date_key",
    "approval_date_key",
    "carrier_date_key",
    "delivery_date_key",
    "estimated_delivery_date_key",
    "delivery_days",
    "estimated_days",
    "delay_days",
    "late_delivery_flag",
    "order_item_count",
    "order_item_value",
    "order_freight_value",
    "payment_record_count",
    "order_payment_value")

check_unique_key(fact_orders, "order_id", "fact_orders")
fact_orders = add_gold_metadata(fact_orders)
save_gold_table(fact_orders, "fact_orders")

# ============================================================
# Cell 12 - Fact 2: Order items
# ============================================================
# Grain: One row per (order_id, order_item_id).
assert_columns(
    order_items,
    [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value"
    ],
    "silver_order_items")

assert_columns(
    orders,
    [
        "order_id",
        "customer_id",
        "order_purchase_timestamp"
    ],
    "silver_orders")

order_lookup = (
    orders
    .select(
        "order_id",
        "customer_id",
        "order_purchase_timestamp"
    ))

product_lookup = dim_product.select("product_id", "product_key")
seller_lookup = dim_seller.select("seller_id", "seller_key")

fact_order_items = (
    order_items
    .join(
        order_lookup,
        on="order_id",
        how="left"
    )
    .join(
        customer_lookup,
        on="customer_id",
        how="left"
    )
    .join(
        product_lookup,
        on="product_id",
        how="left"
    )
    .join(
        seller_lookup,
        on="seller_id",
        how="left"
    ))

fact_order_items = add_date_key(
    fact_order_items,
    "order_purchase_timestamp",
    "purchase_date_key")
fact_order_items = add_date_key(
    fact_order_items,
    "shipping_limit_date",
    "shipping_limit_date_key")

fact_order_items = fact_order_items.select(
    "order_id",
    "order_item_id",
    "customer_key",
    "product_key",
    "seller_key",
    "customer_id",
    "product_id",
    "seller_id",
    "order_purchase_timestamp",
    "shipping_limit_date",
    "purchase_date_key",
    "shipping_limit_date_key",
    "price",
    "freight_value")

check_unique_key(
    fact_order_items,
    ["order_id", "order_item_id"],
    "fact_order_items")
fact_order_items = add_gold_metadata(fact_order_items)
save_gold_table(fact_order_items, "fact_order_items")

# ============================================================
# Cell 13 - Fact 3: Order payments
# ============================================================
# Grain: One row per (order_id, payment_sequential).
assert_columns(
    order_payments,
    [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value"
    ],
    "silver_order_payments")

payment_order_lookup = (
    orders
    .select(
        "order_id",
        "customer_id",
        "order_purchase_timestamp"
    ))

fact_order_payments = (
    order_payments
    .join(
        payment_order_lookup,
        on="order_id",
        how="left"
    )
    .join(
        customer_lookup,
        on="customer_id",
        how="left"
    ))

fact_order_payments = add_date_key(
    fact_order_payments,
    "order_purchase_timestamp",
    "purchase_date_key")

fact_order_payments = fact_order_payments.select(
    "order_id",
    "payment_sequential",
    "customer_key",
    "customer_id",
    "payment_type",
    "payment_installments",
    "payment_value",
    "order_purchase_timestamp",
    "purchase_date_key")

check_unique_key(
    fact_order_payments,
    ["order_id", "payment_sequential"],
    "fact_order_payments")
fact_order_payments = add_gold_metadata(fact_order_payments)
save_gold_table(fact_order_payments, "fact_order_payments")

# ============================================================
# Cell 14 - Fact 4: Order reviews
# ============================================================
# Grain: One distinct source review record.
# The natural review_id is retained as a descriptive identifier,
# but it is NOT used as the unique fact key - 1,603 rows share
# a review_id (Phase 4 warning). The fact key is
# review_record_key = silver_record_hash (MD5 of the data
# columns). Two source rows are only identical if all their
# data columns match, so the grain check below confirms it.
# Comment text is kept in the fact for the later GenAI review
# summary work - it is an attribute, not a measure.
assert_columns(
    order_reviews,
    [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp",
        "silver_record_hash"
    ],
    "silver_order_reviews")

review_order_lookup = (
    orders
    .select(
        "order_id",
        "customer_id"
    ))

fact_order_reviews = (
    order_reviews
    .join(
        review_order_lookup,
        on="order_id",
        how="left"
    )
    .join(
        customer_lookup,
        on="customer_id",
        how="left"
    ))

fact_order_reviews = fact_order_reviews.withColumn(
    "review_record_key",
    F.col("silver_record_hash"))

fact_order_reviews = add_date_key(
    fact_order_reviews,
    "review_creation_date",
    "review_creation_date_key")
fact_order_reviews = add_date_key(
    fact_order_reviews,
    "review_answer_timestamp",
    "review_answer_date_key")

fact_order_reviews = fact_order_reviews.select(
    "review_record_key",
    "review_id",
    "order_id",
    "customer_key",
    "customer_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp",
    "review_creation_date_key",
    "review_answer_date_key")

check_unique_key(
    fact_order_reviews,
    "review_record_key",
    "fact_order_reviews")
fact_order_reviews = add_gold_metadata(fact_order_reviews)
save_gold_table(fact_order_reviews, "fact_order_reviews")

# ============================================================
# Cell 15 - Validate foreign keys
# ============================================================
# This is one of the most important parts of Phase 5. We verify
# that fact records actually match the dimensions. Unmatched
# records are investigated and documented, never deleted to
# make the check pass.
def check_foreign_key(
    fact_df,
    fact_key,
    dimension_df,
    dimension_key,
    fact_table,
    dimension_table):
    missing_count = fact_df.filter(
        F.col(fact_key).isNull()
    ).count()
    unmatched_count = (
        fact_df
        .filter(F.col(fact_key).isNotNull())
        .join(
            dimension_df.select(dimension_key),
            fact_df[fact_key] == dimension_df[dimension_key],
            "left_anti"
        )
        .count()
    )
    print(
        fact_table,
        "->",
        dimension_table,
        "| null foreign keys:",
        missing_count,
        "| unmatched foreign keys:",
        unmatched_count
    )
    add_gold_check(
        fact_table,
        f"FK {fact_key} -> {dimension_table}.{dimension_key}",
        missing_count + unmatched_count,
        f"null={missing_count}, unmatched={unmatched_count}")
    return missing_count, unmatched_count

check_foreign_key(
    fact_orders, "customer_key",
    dim_customer, "customer_key",
    "fact_orders", "dim_customer")
check_foreign_key(
    fact_order_items, "customer_key",
    dim_customer, "customer_key",
    "fact_order_items", "dim_customer")
check_foreign_key(
    fact_order_items, "product_key",
    dim_product, "product_key",
    "fact_order_items", "dim_product")
check_foreign_key(
    fact_order_items, "seller_key",
    dim_seller, "seller_key",
    "fact_order_items", "dim_seller")
check_foreign_key(
    fact_order_payments, "customer_key",
    dim_customer, "customer_key",
    "fact_order_payments", "dim_customer")
check_foreign_key(
    fact_order_reviews, "customer_key",
    dim_customer, "customer_key",
    "fact_order_reviews", "dim_customer")

# ============================================================
# Cell 16 - Validate order references and date keys
# ============================================================
# We will also validate order references and date keys.
# The unknown date key 0 should match the unknown row in
# dim_date, so a fact with a missing date is not "unmatched".
gold_orders = spark.table("fact_orders")
gold_items = spark.table("fact_order_items")
gold_payments = spark.table("fact_order_payments")
gold_reviews = spark.table("fact_order_reviews")
gold_date = spark.table("dim_date")

def count_unmatched_order_ids(fact_df):
    return (
        fact_df
        .filter(F.col("order_id").isNotNull())
        .join(
            gold_orders.select("order_id"),
            on="order_id",
            how="left_anti"
        )
        .count()
    )

unmatched_items = count_unmatched_order_ids(gold_items)
unmatched_payments = count_unmatched_order_ids(gold_payments)
unmatched_reviews = count_unmatched_order_ids(gold_reviews)
print("Unmatched item orders:", unmatched_items)
print("Unmatched payment orders:", unmatched_payments)
print("Unmatched review orders:", unmatched_reviews)
add_gold_check("fact_order_items",
               "Order reference -> fact_orders",
               unmatched_items)
add_gold_check("fact_order_payments",
               "Order reference -> fact_orders",
               unmatched_payments)
add_gold_check("fact_order_reviews",
               "Order reference -> fact_orders",
               unmatched_reviews)

date_relationships = [
    ("fact_orders", "purchase_date_key"),
    ("fact_orders", "approval_date_key"),
    ("fact_orders", "carrier_date_key"),
    ("fact_orders", "delivery_date_key"),
    ("fact_orders", "estimated_delivery_date_key"),
    ("fact_order_items", "purchase_date_key"),
    ("fact_order_items", "shipping_limit_date_key"),
    ("fact_order_payments", "purchase_date_key"),
    ("fact_order_reviews", "review_creation_date_key"),
    ("fact_order_reviews", "review_answer_date_key"),
]
for table_name, key_column in date_relationships:
    df = spark.table(table_name)
    unmatched = (
        df.select(key_column)
        .distinct()
        .join(
            gold_date.select("date_key"),
            df[key_column] == gold_date["date_key"],
            "left_anti"
        )
        .count()
    )
    add_gold_check(
        table_name,
        f"Date key {key_column} -> dim_date",
        unmatched)

# ============================================================
# Cell 17 - Gold modeling log
# ============================================================
# This records how many rows and columns were created in each
# Gold table.
GOLD_TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_orders",
    "fact_order_items",
    "fact_order_payments",
    "fact_order_reviews"]

modeling_log_rows = []
for table_name in GOLD_TABLES:
    df = spark.table(table_name)
    modeling_log_rows.append((
        gold_run_id,
        table_name,
        int(df.count()),
        int(len(df.columns)),
        "SUCCESS",
        GOLD_RUN_TIMESTAMP
    ))

modeling_log_schema = T.StructType([
    T.StructField("gold_run_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_count", T.IntegerType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("created_at", T.TimestampType(), False),
])

modeling_log_df = spark.createDataFrame(
    modeling_log_rows,
    schema=modeling_log_schema)

modeling_log_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold_modeling_log")

print("gold_modeling_log saved.")
display(modeling_log_df.orderBy("table_name"))

# ============================================================
# Cell 18 - Gold quality results
# ============================================================
# TABLE EXISTENCE - every Gold table must exist and have rows.
for table_name in GOLD_TABLES:
    exists = spark.catalog.tableExists(table_name)
    if not exists:
        add_gold_check(table_name, "Table exists", 1,
                       "Table does not exist.")
        continue
    rows = spark.table(table_name).count()
    add_gold_check(table_name, "Table exists and has rows",
                   0 if rows > 0 else 1,
                   f"rows={rows}")

# GRAIN - one row per grain key, no null keys.
grain_definitions = {
    "dim_customer": ["customer_key"],
    "dim_seller": ["seller_key"],
    "dim_product": ["product_key"],
    "dim_date": ["date_key"],
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_order_payments": ["order_id", "payment_sequential"],
    "fact_order_reviews": ["review_record_key"],
}
for table_name, keys in grain_definitions.items():
    df = spark.table(table_name)
    null_condition = None
    for key in keys:
        condition = F.col(key).isNull()
        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )
    null_rows = df.filter(null_condition).count()
    duplicate_groups = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    add_gold_check(table_name, "Grain: no null keys", null_rows)
    add_gold_check(table_name, "Grain: no duplicate keys",
                   duplicate_groups)

gold_quality_schema = T.StructType([
    T.StructField("gold_run_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("check_name", T.StringType(), False),
    T.StructField("issue_count", T.LongType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("details", T.StringType(), True),
    T.StructField("checked_at", T.TimestampType(), False),
])

gold_quality_df = spark.createDataFrame(
    gold_quality_rows,
    schema=gold_quality_schema)

gold_quality_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold_validation_results")

print("gold_validation_results saved (modeling checks).")
print("NOTE: the separate validation notebook will overwrite")
print("this table with its independent results - that is intended.")
display(gold_quality_df.orderBy(
    F.desc("issue_count"),
    "table_name",
    "check_name"))

# ============================================================
# Cell 19 - Final Gold summary
# ============================================================
print("=" * 75)
print("PHASE 5 - GOLD MODEL SUMMARY")
print("=" * 75)
for table_name in GOLD_TABLES:
    df = spark.table(table_name)
    print(
        table_name,
        "| rows:", df.count(),
        "| columns:", len(df.columns)
    )
failed_checks = gold_quality_df.filter(
    F.col("status") == "FAIL").count()
passed_checks = gold_quality_df.filter(
    F.col("status") == "PASS").count()
print("-" * 75)
print("Gold run ID:", gold_run_id)
print("Tables created:", len(GOLD_TABLES))
print("Passed checks:", passed_checks)
print("Failed checks:", failed_checks)
if failed_checks > 0:
    raise ValueError(
        "Gold modeling completed, but validation checks failed. "
        "Investigate gold_validation_results before proceeding."
    )
print("ALL GOLD MODELING CHECKS PASSED.")
