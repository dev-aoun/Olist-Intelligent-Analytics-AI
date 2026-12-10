# ============================================================
# OLIST SILVER CLEANING — DRAFT FOR SESSIONS 4.2+
# Microsoft Fabric / PySpark / Delta Lake
# ============================================================
#
# *** DRAFT — DO NOT RUN YET ***
# Session 4.1 is PROFILING (NB_Olist_Silver_Profiling.py, read-only).
# Run 4.1 first, paste its outputs, and write the transformation
# specification from the REAL profiling numbers. Only then use this
# cleaning notebook, adjusted to match that specification.
# This draft was prepared from the Phase 2 findings only; the
# profiling outputs are the authority and may change the rules.
#
#
# WHAT THIS SESSION DOES (easy words):
#   Bronze = exact copy of the CSVs. Every column is text.
#   Silver = the same data, cleaned just enough to use:
#     1. Fix the types (dates become real dates, prices become numbers).
#     2. Remove the exact duplicate geolocation rows.
#     3. FLAG problems, never silently delete rows.
#   Bronze is never changed. Silver is rebuilt from Bronze every run.
#
# WHAT IT DOES NOT DO (that is later):
#   - No star schema / fact and dimension tables (that is Phase 5 Gold).
#   - No Power BI, no ML features, no review translation.
#
# CLEANING RULES — every rule comes from the Phase 2 findings
# (olist-concept-notes-phase-1-2.md, section 3):
#   R1  Geolocation: 261,831 exact duplicate rows (26% of the file).
#       Remove them. 1,000,163 -> 738,332 rows. Nothing else is removed.
#   R2  Orders: 189 impossible dates — 166 where the carrier date is
#       BEFORE the purchase date, 23 where delivery is BEFORE the
#       carrier date. Keep the row, keep the original dates, add a
#       flag (is_timestamp_valid = false). Never delete an order.
#   R3  Products: 610 products (1.85%) have no category, no name and no
#       description. Keep them, add a flag (is_product_incomplete).
#       Never invent a category.
#   R4  Categories: 13 categories have no English translation. Keep the
#       Portuguese name, leave the English name empty, add a flag.
#   R5  Reviews: review_id is NOT unique (1,603 rows share an id), so
#       never use it as a key and never dedupe on it. Keep all 99,224.
#   R6  Orders: 2,965 orders were never delivered (cancelled). That is
#       normal, not an error — keep them, delivery dates stay empty.
#   R7  One order has no payment. Keep it — Gold will show it as an
#       orphan check, not a Silver error.
#   R8  Zip codes stay as TEXT (a leading zero matters). Prices and
#       weights become numbers. Review score becomes a whole number.
#
# EXPECTED RESULT (check your run against this):
#   Table              Bronze rows   Silver rows   Change
#   silver_customers      99,441        99,441    none
#   silver_geolocation 1,000,163       738,332    -261,831 duplicates
#   silver_order_items    112,650       112,650    none
#   silver_order_payments 103,886       103,886    none
#   silver_order_reviews   99,224        99,224    none
#   silver_orders          99,441        99,441    none
#   silver_products        32,951        32,951    none
#   silver_sellers          3,095         3,095    none
#   silver_category_translation 71           71    none
#   Flags to see: 189 orders is_timestamp_valid = false,
#   610 products is_product_incomplete = true,
#   13 categories with no English name.
#
# HOW TO RUN IT (same as Phase 3):
#   1. New item -> Notebook, name it NB_Olist_Silver_Cleaning
#   2. Attach LH_Olist_Commerce
#   3. Cell 1 = the parameter cell below. Cell 2 = the rest.
#   4. Run all. Paste the summary output here and I will check it.
# ============================================================

# ------------------------------------------------------------
# CELL 1 — PARAMETERS (mark this cell as the Parameter cell)
# ------------------------------------------------------------
# load_mode = "full"   # Silver is always rebuilt from Bronze

# ------------------------------------------------------------
# CELL 2 — SILVER CLEANING
# ------------------------------------------------------------

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
import uuid

# --- Run setup (same pattern as the Bronze notebook) ---

load_mode = str(load_mode).strip().lower()
if load_mode != "full":
    raise ValueError("Silver is always a full rebuild. load_mode must be 'full'.")

batch_id = str(uuid.uuid4())
started_utc = datetime.now(timezone.utc).isoformat()
print("BATCH ID:", batch_id)
print("LOAD MODE:", load_mode)

# --- Helpers ---

def to_ts(col_name):
    # Olist timestamps look like "2018-01-01 00:00:00"
    return F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss")

validation_rows = []

def record(table, bronze_count, silver_count, removed, flagged, note):
    validation_rows.append((
        batch_id, table, str(bronze_count), str(silver_count),
        str(removed), str(flagged), note,
        started_utc, datetime.now(timezone.utc).isoformat(),
    ))
    print(f"{table}: bronze={bronze_count} silver={silver_count} "
          f"removed={removed} flagged={flagged} — {note}")

# ------------------------------------------------------------
# 1. CUSTOMERS — only fix types (zip stays text)
# ------------------------------------------------------------

bronze_customers = spark.table("bronze_customers")
silver_customers = (
    bronze_customers
    .withColumn("customer_zip_code_prefix",
                F.col("customer_zip_code_prefix").cast("string"))
)
silver_customers.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_customers")
record("silver_customers", bronze_customers.count(),
       silver_customers.count(), 0, 0, "Types fixed, no rows removed.")

# ------------------------------------------------------------
# 2. GEOLOCATION — R1: remove exact duplicate rows
# ------------------------------------------------------------

bronze_geo = spark.table("bronze_geolocation")
bronze_geo_count = bronze_geo.count()
silver_geo = (
    bronze_geo
    .dropDuplicates()  # exact duplicate on ALL columns
    .withColumn("geolocation_lat", F.col("geolocation_lat").cast("double"))
    .withColumn("geolocation_lng", F.col("geolocation_lng").cast("double"))
)
silver_geo.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_geolocation")
removed_geo = bronze_geo_count - silver_geo.count()
record("silver_geolocation", bronze_geo_count, silver_geo.count(),
       removed_geo, 0,
       f"Exact duplicates removed. Expected 261,831; got {removed_geo}.")
if removed_geo != 261831:
    print("WARNING: duplicate count is not 261,831 — check before Phase 5.")

# ------------------------------------------------------------
# 3. ORDER ITEMS — prices become numbers
# ------------------------------------------------------------

bronze_items = spark.table("bronze_order_items")
silver_items = (
    bronze_items
    .withColumn("shipping_limit_date",
                to_ts("shipping_limit_date").cast("date"))
    .withColumn("price", F.col("price").cast("decimal(10,2)"))
    .withColumn("freight_value", F.col("freight_value").cast("decimal(10,2)"))
)
silver_items.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_order_items")
record("silver_order_items", bronze_items.count(),
       silver_items.count(), 0, 0, "Prices cast to decimal, no rows removed.")

# ------------------------------------------------------------
# 4. ORDER PAYMENTS — values become numbers
# ------------------------------------------------------------

bronze_payments = spark.table("bronze_order_payments")
silver_payments = (
    bronze_payments
    .withColumn("payment_installments",
                F.col("payment_installments").cast("int"))
    .withColumn("payment_value", F.col("payment_value").cast("decimal(10,2)"))
)
silver_payments.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_order_payments")
record("silver_order_payments", bronze_payments.count(),
       silver_payments.count(), 0, 0, "Values cast, no rows removed.")

# ------------------------------------------------------------
# 5. ORDER REVIEWS — R5: never dedupe on review_id
# ------------------------------------------------------------

bronze_reviews = spark.table("bronze_order_reviews")
silver_reviews = (
    bronze_reviews
    .withColumn("review_score", F.col("review_score").cast("int"))
    .withColumn("review_creation_date", to_ts("review_creation_date"))
    .withColumn("review_answer_timestamp", to_ts("review_answer_timestamp"))
)
silver_reviews.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_order_reviews")
record("silver_order_reviews", bronze_reviews.count(),
       silver_reviews.count(), 0, 0,
       "Score cast to int. No dedupe: review_id is not unique.")

# ------------------------------------------------------------
# 6. ORDERS — R2: flag the 189 impossible dates, keep every row
# ------------------------------------------------------------

bronze_orders = spark.table("bronze_orders")
silver_orders = (
    bronze_orders
    .withColumn("order_purchase_timestamp", to_ts("order_purchase_timestamp"))
    .withColumn("order_approved_at", to_ts("order_approved_at"))
    .withColumn("order_delivered_carrier_date",
                to_ts("order_delivered_carrier_date"))
    .withColumn("order_delivered_customer_date",
                to_ts("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date",
                to_ts("order_estimated_delivery_date"))
    .withColumn(
        "is_timestamp_valid",
        ~(
            (F.col("order_delivered_carrier_date").isNotNull()
             & (F.col("order_delivered_carrier_date")
                < F.col("order_purchase_timestamp")))
            | (F.col("order_delivered_customer_date").isNotNull()
               & F.col("order_delivered_carrier_date").isNotNull()
               & (F.col("order_delivered_customer_date")
                  < F.col("order_delivered_carrier_date")))
        )
    )
)
silver_orders.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_orders")
flagged_orders = silver_orders.filter(F.col("is_timestamp_valid") == False).count()
record("silver_orders", bronze_orders.count(), silver_orders.count(),
       0, flagged_orders,
       f"Impossible dates flagged, rows kept. Expected 189; got {flagged_orders}.")
if flagged_orders != 189:
    print("WARNING: flagged orders are not 189 — check before Phase 5.")

# ------------------------------------------------------------
# 7. PRODUCTS — R3: flag the 610 incomplete products
# ------------------------------------------------------------

bronze_products = spark.table("bronze_products")
silver_products = (
    bronze_products
    .withColumn("product_name_lenght",
                F.col("product_name_lenght").cast("int"))
    .withColumn("product_description_lenght",
                F.col("product_description_lenght").cast("int"))
    .withColumn("product_photos_qty",
                F.col("product_photos_qty").cast("int"))
    .withColumn("product_weight_g", F.col("product_weight_g").cast("int"))
    .withColumn("product_length_cm", F.col("product_length_cm").cast("int"))
    .withColumn("product_height_cm", F.col("product_height_cm").cast("int"))
    .withColumn("product_width_cm", F.col("product_width_cm").cast("int"))
    .withColumn(
        "is_product_incomplete",
        F.col("product_category_name").isNull()
        & F.col("product_name_lenght").isNull()
        & F.col("product_description_lenght").isNull()
    )
)
silver_products.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_products")
flagged_products = silver_products.filter(
    F.col("is_product_incomplete") == True).count()
record("silver_products", bronze_products.count(),
       silver_products.count(), 0, flagged_products,
       f"Incomplete products flagged, rows kept. Expected 610; got {flagged_products}.")

# ------------------------------------------------------------
# 8. SELLERS — only fix types (zip stays text)
# ------------------------------------------------------------

bronze_sellers = spark.table("bronze_sellers")
silver_sellers = bronze_sellers  # no numeric columns to cast
silver_sellers.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_sellers")
record("silver_sellers", bronze_sellers.count(),
       silver_sellers.count(), 0, 0, "No type fixes needed, no rows removed.")

# ------------------------------------------------------------
# 9. CATEGORY TRANSLATION — R4: flag the 13 untranslated
# ------------------------------------------------------------

bronze_cat = spark.table("bronze_category_translation")
silver_cat = bronze_cat.withColumn(
    "is_translation_missing",
    F.col("product_category_name_english").isNull()
)
silver_cat.write.format("delta").mode("overwrite") \
    .saveAsTable("silver_category_translation")
flagged_cat = silver_cat.filter(
    F.col("is_translation_missing") == True).count()
record("silver_category_translation", bronze_cat.count(),
       silver_cat.count(), 0, flagged_cat,
       f"Untranslated categories flagged. Expected 13; got {flagged_cat}.")

# ------------------------------------------------------------
# 10. VALIDATION TABLE — the evidence for Phase 4
# ------------------------------------------------------------

validation_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("silver_table", T.StringType(), False),
    T.StructField("bronze_rows", T.StringType(), False),
    T.StructField("silver_rows", T.StringType(), False),
    T.StructField("rows_removed", T.StringType(), False),
    T.StructField("rows_flagged", T.StringType(), False),
    T.StructField("note", T.StringType(), True),
    T.StructField("started_utc", T.StringType(), False),
    T.StructField("finished_utc", T.StringType(), False),
])

validation_df = spark.createDataFrame(validation_rows, schema=validation_schema)
validation_df.write.format("delta").mode("append") \
    .saveAsTable("silver_validation_results")

print("\n========== SILVER CLEANING SUMMARY ==========")
print("BATCH ID:", batch_id)
validation_df.show(truncate=False)

# Final check: only geolocation may lose rows.
total_removed = sum(int(r[4]) for r in validation_rows)
if total_removed != 261831:
    raise RuntimeError(
        f"Expected 261,831 rows removed in total (geolocation only), "
        f"got {total_removed}. Check the warnings above before Phase 5."
    )

print("\nSUCCESS: Silver cleaning done. 9 silver tables + silver_validation_results.")
print("Next: Phase 5 Gold (star schema) — only after this output is checked.")
