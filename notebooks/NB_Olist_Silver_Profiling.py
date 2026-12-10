# ============================================================
# NB_Olist_Silver_Profiling — Session 4.1
# Microsoft Fabric / PySpark / Delta Lake
# ------------------------------------------------------------
# Purpose: profile all 9 Bronze tables BEFORE writing Silver,
# so every transformation decision is based on real numbers.
# Read-only: this notebook changes NOTHING. It only reads
# Bronze and prints the profile.
# Attach LH_Olist_Commerce as the default Lakehouse.
# ============================================================

# ==================== CELL 1 — PARAMETERS ====================
# Mark this cell as the notebook Parameter cell.
batch_id = ""


# ==================== CELL 2 — SETUP ====================
# Session 4.1 — Silver profiling
# Microsoft Fabric / PySpark
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
import json
import uuid

if not batch_id:
    batch_id = str(uuid.uuid4())

print("PROFILE BATCH ID:", batch_id)
print("RUN AT (UTC):", datetime.now(timezone.utc).isoformat())

BRONZE_TABLES = [
    "bronze_customers",
    "bronze_geolocation",
    "bronze_order_items",
    "bronze_order_payments",
    "bronze_order_reviews",
    "bronze_orders",
    "bronze_products",
    "bronze_sellers",
    "bronze_category_translation",
]

# Candidate keys to test (None = no reliable key, full load only).
CANDIDATE_KEYS = {
    "bronze_customers": ["customer_id"],
    "bronze_geolocation": [],
    "bronze_order_items": ["order_id", "order_item_id"],
    "bronze_order_payments": ["order_id", "payment_sequential"],
    "bronze_order_reviews": [],
    "bronze_orders": ["order_id"],
    "bronze_products": ["product_id"],
    "bronze_sellers": ["seller_id"],
    "bronze_category_translation": ["product_category_name"],
}

# Columns that must never be null in an accepted Silver row.
REQUIRED_COLUMNS = {
    "bronze_customers": ["customer_id"],
    "bronze_geolocation": ["geolocation_zip_code_prefix"],
    "bronze_order_items": ["order_id", "order_item_id"],
    "bronze_order_payments": ["order_id", "payment_sequential"],
    "bronze_order_reviews": ["review_id", "order_id"],
    "bronze_orders": ["order_id"],
    "bronze_products": ["product_id"],
    "bronze_sellers": ["seller_id"],
    "bronze_category_translation": ["product_category_name"],
}

# Columns the Bronze audit said to check (Phase 2 findings).
TECHNICAL_COLUMNS = ["source_file", "ingestion_timestamp", "ingestion_batch_id"]


def null_count(df, column):
    """Rows where the column is null or an empty string."""
    return df.filter(
        F.col(column).isNull() | (F.col(column) == "")
    ).count()


def duplicate_key_rows(df, keys):
    """Rows beyond the first for each key value (0 = key is unique)."""
    if not keys:
        return None
    grouped = df.groupBy(*keys).count()
    extra = (
        grouped
        .filter(F.col("count") > 1)
        .select((F.col("count") - 1).alias("extra"))
        .agg(F.sum("extra").alias("extra_rows"))
        .collect()[0]["extra_rows"]
    )
    return int(extra) if extra is not None else 0


# ==================== CELL 3 — PER-TABLE PROFILE ====================
# Row count, schema, nulls per column, exact duplicates, key check.
profile_rows = []

for table in BRONZE_TABLES:
    df = spark.table(table)
    total = df.count()
    columns = df.columns
    data_columns = [c for c in columns if c not in TECHNICAL_COLUMNS]

    print("\n==============================================")
    print("TABLE:", table, "| ROWS:", total)
    print("COLUMNS:", len(columns), "| DATA COLUMNS:", len(data_columns))
    for field in df.schema.fields:
        print(f"  - {field.name}: {field.dataType.simpleString()}")

    # Nulls per column (data columns only).
    nulls = {}
    for column in data_columns:
        n = null_count(df, column)
        nulls[column] = n
        flag = "  <-- NULLS" if n > 0 else ""
        print(f"  NULLS {column}: {n} ({round(100.0 * n / total, 2) if total else 0}%){flag}")

    # Exact duplicate rows (whole row identical, ignoring technical columns).
    exact_dups = total - df.select(*data_columns).distinct().count()
    print("EXACT DUPLICATE ROWS:", exact_dups)

    # Candidate key uniqueness.
    keys = CANDIDATE_KEYS.get(table, [])
    key_dup_rows = duplicate_key_rows(df, keys)
    if keys:
        distinct_keys = df.select(*keys).distinct().count()
        print(f"KEY {keys}: distinct {distinct_keys} / rows {total} | extra rows on duplicates: {key_dup_rows}")
    else:
        print("KEY: none (no reliable unique key — full load only)")

    # Required-column nulls.
    required_nulls = {
        c: nulls.get(c, 0) for c in REQUIRED_COLUMNS.get(table, [])
    }
    print("REQUIRED-COLUMN NULLS:", required_nulls)

    profile_rows.append((
        batch_id, table, total, len(columns),
        json.dumps(nulls), int(exact_dups),
        ",".join(keys) if keys else "",
        int(key_dup_rows) if key_dup_rows is not None else None,
        json.dumps(required_nulls),
        datetime.now(timezone.utc).isoformat(),
    ))

print("\nPROFILE DONE — 9 tables.")


# ==================== CELL 4 — KEY & RELATIONSHIP CHECKS ====================
# These numbers decide the Silver grain and the quarantine rules.
print("\n========== KEY & RELATIONSHIP CHECKS ==========")

# 4.1 review_id is NOT unique (Phase 2: 1,603 rows share an id).
reviews = spark.table("bronze_order_reviews")
review_id_dups = (
    reviews.groupBy("review_id").count()
    .filter(F.col("count") > 1)
    .agg(F.sum(F.col("count")).alias("rows_on_dup_ids"))
    .collect()[0]["rows_on_dup_ids"]
)
print("REVIEW rows on a duplicated review_id:", review_id_dups)
print("REVIEW distinct review_id:", reviews.select("review_id").distinct().count())
print("REVIEW distinct order_id:", reviews.select("order_id").distinct().count())
print("REVIEW rows sharing (order_id, review_creation_date):",
      reviews.groupBy("order_id", "review_creation_date").count()
      .filter(F.col("count") > 1).count(), "(groups)")

# 4.2 customer_unique_id repeats (must NOT be used to dedupe customers).
customers = spark.table("bronze_customers")
print("CUSTOMERS distinct customer_id:", customers.select("customer_id").distinct().count())
print("CUSTOMERS distinct customer_unique_id:", customers.select("customer_unique_id").distinct().count())

# 4.3 Geolocation: exact duplicates + many coordinates per prefix.
geo = spark.table("bronze_geolocation")
print("GEO distinct zip prefixes:", geo.select("geolocation_zip_code_prefix").distinct().count())
print("GEO distinct (prefix, lat, lng):",
      geo.select("geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng").distinct().count())
print("GEO invalid lat (outside -90..90):",
      geo.filter(~F.col("geolocation_lat").cast("double").between(-90, 90)).count())
print("GEO invalid lng (outside -180..180):",
      geo.filter(~F.col("geolocation_lng").cast("double").between(-180, 180)).count())
print("GEO null lat or lng:",
      geo.filter(F.col("geolocation_lat").isNull() | F.col("geolocation_lng").isNull()).count())

# 4.4 Foreign keys: child rows with no parent.
orders = spark.table("bronze_orders")
items = spark.table("bronze_order_items")
payments = spark.table("bronze_order_payments")
products = spark.table("bronze_products")
sellers = spark.table("bronze_sellers")

print("ORDERS with customer_id not in customers:",
      orders.join(customers, on="customer_id", how="left_anti").count())
print("ITEMS with order_id not in orders:",
      items.join(orders, on="order_id", how="left_anti").count())
print("ITEMS with product_id not in products:",
      items.join(products, on="product_id", how="left_anti").count())
print("ITEMS with seller_id not in sellers:",
      items.join(sellers, on="seller_id", how="left_anti").count())
print("PAYMENTS with order_id not in orders:",
      payments.join(orders, on="order_id", how="left_anti").count())
print("REVIEWS with order_id not in orders:",
      reviews.join(orders, on="order_id", how="left_anti").count())
print("ORDERS with no payment:",
      orders.join(payments, on="order_id", how="left_anti").count())
print("ORDERS with no order item:",
      orders.join(items, on="order_id", how="left_anti").count())


# ==================== CELL 5 — VALUE & TIMESTAMP CHECKS ====================
print("\n========== VALUE & TIMESTAMP CHECKS ==========")

# Orders: timestamps are strings in Bronze — parse and test the sequence.
o = (
    orders
    .withColumn("purchase_ts", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("approved_ts", F.to_timestamp("order_approved_at"))
    .withColumn("carrier_ts", F.to_timestamp("order_delivered_carrier_date"))
    .withColumn("delivered_ts", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("estimated_ts", F.to_timestamp("order_estimated_delivery_date"))
)
print("ORDERS purchase timestamp fails to parse:",
      o.filter(F.col("purchase_ts").isNull() & F.col("order_purchase_timestamp").isNotNull()).count())
print("ORDERS carrier date BEFORE purchase:",
      o.filter(F.col("carrier_ts") < F.col("purchase_ts")).count())
print("ORDERS delivered BEFORE carrier:",
      o.filter(F.col("delivered_ts") < F.col("carrier_ts")).count())
print("ORDERS delivered AFTER estimated (late):",
      o.filter(F.col("delivered_ts") > F.col("estimated_ts")).count())
print("ORDERS delivered, with no estimated date:",
      o.filter(F.col("delivered_ts").isNotNull() & F.col("estimated_ts").isNull()).count())
print("ORDERS status values:")
o.groupBy("order_status").count().orderBy(F.desc("count")).show(truncate=False)

# Reviews: scores must be 1-5.
print("REVIEWS score outside 1-5:",
      reviews.filter(~F.col("review_score").cast("int").between(1, 5)).count())
print("REVIEWS null score:",
      reviews.filter(F.col("review_score").isNull()).count())
print("REVIEWS null title:", reviews.filter(F.col("review_comment_title").isNull()).count())
print("REVIEWS null message:", reviews.filter(F.col("review_comment_message").isNull()).count())

# Payments: values and installments.
print("PAYMENTS negative payment_value:",
      payments.filter(F.col("payment_value").cast("decimal(18,2)") < 0).count())
print("PAYMENTS installments <= 0:",
      payments.filter(F.col("payment_installments").cast("int") <= 0).count())
print("PAYMENTS type values:")
payments.groupBy("payment_type").count().orderBy(F.desc("count")).show(truncate=False)

# Order items: price / freight.
print("ITEMS negative price:",
      items.filter(F.col("price").cast("decimal(18,2)") < 0).count())
print("ITEMS negative freight:",
      items.filter(F.col("freight_value").cast("decimal(18,2)") < 0).count())

# Products: missing descriptive fields (Phase 2: 610 products).
print("PRODUCTS null category:", products.filter(F.col("product_category_name").isNull()).count())
print("PRODUCTS null name:", products.filter(F.col("product_name_lenght").isNull()).count())
print("PRODUCTS null description:", products.filter(F.col("product_description_lenght").isNull()).count())
print("PRODUCTS null photos:", products.filter(F.col("product_photos_qty").isNull()).count())
print("PRODUCTS missing ALL of category/name/description/photos:",
      products.filter(
          F.col("product_category_name").isNull()
          & F.col("product_name_lenght").isNull()
          & F.col("product_description_lenght").isNull()
          & F.col("product_photos_qty").isNull()
      ).count())
print("PRODUCTS categories with no English translation:",
      products.join(
          spark.table("bronze_category_translation"),
          on="product_category_name", how="left_anti"
      ).select("product_category_name").distinct().count())


# ==================== CELL 6 — SAVE PROFILE ====================
profile_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_count", T.IntegerType(), False),
    T.StructField("nulls_json", T.StringType(), False),
    T.StructField("exact_duplicate_rows", T.LongType(), False),
    T.StructField("candidate_keys", T.StringType(), True),
    T.StructField("duplicate_key_extra_rows", T.LongType(), True),
    T.StructField("required_nulls_json", T.StringType(), False),
    T.StructField("profiled_utc", T.StringType(), False),
])

profile_df = spark.createDataFrame(profile_rows, schema=profile_schema)
profile_df.show(truncate=False)
(
    profile_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver_profile_results")
)

print("\nSUCCESS: Silver profiling done. Results saved to silver_profile_results.")
print("Next: paste the outputs here, and we write the transformation specification.")
