# ============================================================
# NB_Olist_Silver_Transformations — Phase 4 Silver Layer
# Microsoft Fabric / PySpark / Delta Lake
# ------------------------------------------------------------
# COMPLETE FILE — replaces the truncated code in the Phase 4
# plan pasted on 2026-12-03. That paste was cut off in the
# middle of Cells 2, 3, 4, 5, 6, 7, 8, 10, 13 and 15, so it
# cannot run as pasted. This file is the full, finished version.
#
# HOW TO USE IT IN FABRIC:
#   1. New item -> Notebook, name it NB_Olist_Silver_Transformations
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste ONE cell at a time (each "# CELL N" block is one cell)
#   4. Mark Cell 1 as the Parameter cell
#   5. Run all, top to bottom. Do NOT run the pipeline first —
#      test the notebook directly, then build the pipeline.
#
# WHAT IT DOES (easy words):
#   Bronze = exact copy of the CSVs, every column is text.
#   Silver = the same data, cleaned just enough to use:
#     - dates become real dates, prices become numbers
#     - text is trimmed, cities/states/payment types are standard
#     - exact duplicate rows are removed (only geolocation has many)
#     - problems are FLAGGED with dq_ columns, rows are NOT deleted
#   Bronze is never changed. Silver is rebuilt from Bronze each run.
#
# THREE FIXES vs the pasted plan (so the notebook really runs):
#   F1. Bronze technical columns (source_file, ingestion_timestamp,
#       ingestion_batch_id) are dropped BEFORE dedup and hashing.
#       If they stayed, every row would look different and no
#       duplicate could ever be found.
#   F2. The helper add_silver_metadata(df) computes the record hash
#       itself, from the data columns only, before adding the three
#       metadata columns. The pasted snippet called it with a
#       half-written argument and no definition.
#   F3. Cell 15 (quality checks) and Cell 16 (summary) are complete.
#       The paste stopped mid-list, and Cell 16 used a quality_df
#       that was never defined. Both are fixed here.
#
# EXPECTED RESULT (from Phase 2 findings — check your run):
#   silver_geolocation loses ~261,831 exact duplicate rows
#   (1,000,163 -> ~738,332). Every other table should keep the
#   same row count as Bronze. If a count is different, that is a
#   finding to report — do not force it to match.
#   Flags you should see: ~189 orders with impossible dates,
#   ~610 incomplete products, 13 categories with no English name,
#   repeated review_id values flagged, not deleted.
# ============================================================


# ==================== CELL 1 — PARAMETERS ====================
# Mark this cell as the notebook's Parameter cell.
load_mode = "full"
silver_run_id = ""
# Full mode rebuilds the Silver tables from Bronze.
# Do not change this to incremental during Phase 4.


# ==================== CELL 2 — IMPORTS AND CONFIGURATION ====================
from datetime import datetime, timezone
import uuid
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

if load_mode.lower() != "full":
    raise ValueError(
        "Phase 4 currently supports full Silver rebuilds only."
    )

if not silver_run_id:
    silver_run_id = str(uuid.uuid4())

RUN_TIMESTAMP = datetime.now(timezone.utc).replace(tzinfo=None)
print("Silver Run ID:", silver_run_id)
print("Run Timestamp:", RUN_TIMESTAMP)

TABLES = {
    "customers": {
        "source": "bronze_customers",
        "target": "silver_customers",
        "required": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
        ]
    },
    "geolocation": {
        "source": "bronze_geolocation",
        "target": "silver_geolocation",
        "required": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state"
        ]
    },
    "order_items": {
        "source": "bronze_order_items",
        "target": "silver_order_items",
        "required": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value"
        ]
    },
    "order_payments": {
        "source": "bronze_order_payments",
        "target": "silver_order_payments",
        "required": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value"
        ]
    },
    "order_reviews": {
        "source": "bronze_order_reviews",
        "target": "silver_order_reviews",
        "required": [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp"
        ]
    },
    "orders": {
        "source": "bronze_orders",
        "target": "silver_orders",
        "required": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]
    },
    "products": {
        "source": "bronze_products",
        "target": "silver_products",
        "required": [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm"
        ]
    },
    "sellers": {
        "source": "bronze_sellers",
        "target": "silver_sellers",
        "required": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        ]
    },
    "category_translation": {
        "source": "bronze_category_translation",
        "target": "silver_category_translation",
        "required": [
            "product_category_name",
            "product_category_name_english"
        ]
    },
}

# Bronze technical columns added by the ingestion notebook.
# They are lineage, not business data — Silver drops them (fix F1).
BRONZE_TECHNICAL_COLUMNS = [
    "source_file",
    "ingestion_timestamp",
    "ingestion_batch_id",
]


# ==================== CELL 3 — HELPER FUNCTIONS ====================
def read_bronze_table(table_name, required_columns):
    df = spark.table(table_name)
    missing = [
        c for c in required_columns
        if c not in df.columns
    ]
    if missing:
        raise ValueError(
            f"{table_name} is missing required columns: {missing}"
        )
    return df


def drop_bronze_metadata(df):
    """Drop Bronze lineage columns so dedup and hashing see data only."""
    keep = [c for c in df.columns if c not in BRONZE_TECHNICAL_COLUMNS]
    return df.select(*keep)


def clean_text(column_name):
    """
    Trim leading/trailing whitespace and convert empty strings to null.
    Null stays null.
    """
    value = F.trim(F.col(column_name).cast("string"))
    return (
        F.when(value == "", None)
        .otherwise(value)
    )


def normalize_city(column_name):
    """
    Standardize city text without translating or guessing names:
    trim, collapse repeated spaces, lower case, then title case.
    Example: "  SAO   PAULO " -> "Sao Paulo". Null stays null.
    """
    cleaned = clean_text(column_name)
    return (
        F.when(
            cleaned.isNull(),
            None
        ).otherwise(
            F.initcap(
                F.lower(
                    F.regexp_replace(cleaned, "\\s+", " ")
                )
            )
        )
    )


def add_silver_metadata(df):
    """
    Add the three Silver technical columns (fix F2).
    The record hash is computed from the data columns only,
    BEFORE the metadata columns are added, so identical data
    rows get an identical hash. RUN_TIMESTAMP is fixed for the
    whole run, so it never breaks deduplication.
    """
    data_columns = df.columns
    hash_expr = F.md5(
        F.concat_ws(
            "||",
            *[
                F.coalesce(F.col(c).cast("string"), F.lit(""))
                for c in data_columns
            ]
        )
    )
    return (
        df
        .withColumn("silver_record_hash", hash_expr)
        .withColumn("silver_run_id", F.lit(silver_run_id))
        .withColumn("silver_processed_at", F.lit(RUN_TIMESTAMP))
    )


# ==================== CELL 4 — CUSTOMER TRANSFORMATION ====================
def transform_customers(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("customer_id", clean_text("customer_id"))
        .withColumn(
            "customer_unique_id",
            clean_text("customer_unique_id")
        )
        .withColumn(
            "customer_zip_code_prefix",
            F.lpad(
                clean_text("customer_zip_code_prefix"),
                5,
                "0"
            )
        )
        .withColumn(
            "customer_city",
            normalize_city("customer_city")
        )
        .withColumn(
            "customer_state",
            F.upper(clean_text("customer_state"))
        )
        .withColumn(
            "dq_missing_customer_id",
            F.col("customer_id").isNull()
        )
        .withColumn(
            "dq_missing_customer_unique_id",
            F.col("customer_unique_id").isNull()
        )
        .withColumn(
            "dq_invalid_zip",
            F.col("customer_zip_code_prefix").isNull()
            | ~F.col("customer_zip_code_prefix").rlike("^[0-9]{5}$")
        )
    )
    # Same customer_id on more than one row is flagged, never deleted.
    # (customer_unique_id repeats by design — never dedupe on it.)
    customer_window = Window.partitionBy("customer_id")
    df = df.withColumn(
        "dq_duplicate_customer_id",
        F.when(
            F.col("customer_id").isNull(),
            False
        ).otherwise(
            F.count("*").over(customer_window) > 1
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 5 — GEOLOCATION TRANSFORMATION ====================
def transform_geolocation(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn(
            "geolocation_zip_code_prefix",
            F.lpad(
                clean_text("geolocation_zip_code_prefix"),
                5,
                "0"
            )
        )
        .withColumn(
            "geolocation_lat",
            F.col("geolocation_lat").cast("double")
        )
        .withColumn(
            "geolocation_lng",
            F.col("geolocation_lng").cast("double")
        )
        .withColumn(
            "geolocation_city",
            normalize_city("geolocation_city")
        )
        .withColumn(
            "geolocation_state",
            F.upper(clean_text("geolocation_state"))
        )
        .withColumn(
            "dq_invalid_latitude",
            F.col("geolocation_lat").isNull()
            | (F.col("geolocation_lat") < -90)
            | (F.col("geolocation_lat") > 90)
        )
        .withColumn(
            "dq_invalid_longitude",
            F.col("geolocation_lng").isNull()
            | (F.col("geolocation_lng") < -180)
            | (F.col("geolocation_lng") > 180)
        )
        .withColumn(
            "dq_missing_zip",
            F.col("geolocation_zip_code_prefix").isNull()
        )
    )
    # Multiple coordinates per ZIP prefix are kept on purpose.
    # Only exact duplicate rows (same prefix + lat + lng + city
    # + state) are removed later, in the execute step.
    return add_silver_metadata(df)


# ==================== CELL 6 — ORDER ITEMS TRANSFORMATION ====================
def transform_order_items(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("order_id", clean_text("order_id"))
        .withColumn(
            "order_item_id",
            F.col("order_item_id").cast("int")
        )
        .withColumn("product_id", clean_text("product_id"))
        .withColumn("seller_id", clean_text("seller_id"))
        .withColumn(
            "shipping_limit_date",
            F.to_timestamp("shipping_limit_date")
        )
        .withColumn(
            "price",
            F.col("price").cast(T.DecimalType(18, 2))
        )
        .withColumn(
            "freight_value",
            F.col("freight_value").cast(T.DecimalType(18, 2))
        )
        .withColumn(
            "dq_invalid_item_key",
            F.col("order_id").isNull()
            | F.col("order_item_id").isNull()
        )
        .withColumn(
            "dq_negative_price",
            F.col("price").isNotNull() & (F.col("price") < 0)
        )
        .withColumn(
            "dq_negative_freight",
            F.col("freight_value").isNotNull()
            & (F.col("freight_value") < 0)
        )
        .withColumn(
            "dq_missing_price",
            F.col("price").isNull()
        )
        .withColumn(
            "dq_missing_product_id",
            F.col("product_id").isNull()
        )
        .withColumn(
            "dq_missing_seller_id",
            F.col("seller_id").isNull()
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 7 — ORDER PAYMENTS TRANSFORMATION ====================
def transform_order_payments(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("order_id", clean_text("order_id"))
        .withColumn(
            "payment_sequential",
            F.col("payment_sequential").cast("int")
        )
        .withColumn(
            "payment_type",
            F.upper(clean_text("payment_type"))
        )
        .withColumn(
            "payment_installments",
            F.col("payment_installments").cast("int")
        )
        .withColumn(
            "payment_value",
            F.col("payment_value").cast(T.DecimalType(18, 2))
        )
        .withColumn(
            "dq_invalid_payment_key",
            F.col("order_id").isNull()
            | F.col("payment_sequential").isNull()
        )
        .withColumn(
            "dq_negative_payment",
            F.col("payment_value").isNotNull()
            & (F.col("payment_value") < 0)
        )
        .withColumn(
            "dq_missing_payment_value",
            F.col("payment_value").isNull()
        )
        .withColumn(
            "dq_invalid_installments",
            F.col("payment_installments").isNull()
            | (F.col("payment_installments") <= 0)
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 8 — ORDER REVIEWS TRANSFORMATION ====================
def transform_order_reviews(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("review_id", clean_text("review_id"))
        .withColumn("order_id", clean_text("order_id"))
        .withColumn(
            "review_score",
            F.col("review_score").cast("int")
        )
        .withColumn(
            "review_comment_title",
            clean_text("review_comment_title")
        )
        .withColumn(
            "review_comment_message",
            clean_text("review_comment_message")
        )
        .withColumn(
            "review_creation_date",
            F.to_timestamp("review_creation_date")
        )
        .withColumn(
            "review_answer_timestamp",
            F.to_timestamp("review_answer_timestamp")
        )
        .withColumn(
            "dq_missing_review_id",
            F.col("review_id").isNull()
        )
        .withColumn(
            "dq_missing_order_id",
            F.col("order_id").isNull()
        )
        .withColumn(
            "dq_invalid_score",
            F.col("review_score").isNull()
            | (F.col("review_score") < 1)
            | (F.col("review_score") > 5)
        )
        .withColumn(
            "dq_answer_before_creation",
            F.col("review_answer_timestamp").isNotNull()
            & F.col("review_creation_date").isNotNull()
            & (F.col("review_answer_timestamp")
               < F.col("review_creation_date"))
        )
    )
    # Repeated review_id values are FLAGGED, not deleted.
    # Phase 2 found 1,603 rows sharing an id — the grain is the
    # source review record, not review_id. dq_review_id_count
    # tells you how many rows share that id.
    review_window = Window.partitionBy("review_id")
    df = (
        df
        .withColumn(
            "dq_duplicate_review_id",
            F.when(
                F.col("review_id").isNull(),
                False
            ).otherwise(
                F.count("*").over(review_window) > 1
            )
        )
        .withColumn(
            "dq_review_id_count",
            F.when(
                F.col("review_id").isNull(),
                0
            ).otherwise(
                F.count("*").over(review_window)
            )
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 9 — ORDERS TRANSFORMATION ====================
def transform_orders(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("order_id", clean_text("order_id"))
        .withColumn("customer_id", clean_text("customer_id"))
        .withColumn(
            "order_status",
            F.lower(clean_text("order_status"))
        )
        .withColumn(
            "order_purchase_timestamp",
            F.to_timestamp("order_purchase_timestamp")
        )
        .withColumn(
            "order_approved_at",
            F.to_timestamp("order_approved_at")
        )
        .withColumn(
            "order_delivered_carrier_date",
            F.to_timestamp("order_delivered_carrier_date")
        )
        .withColumn(
            "order_delivered_customer_date",
            F.to_timestamp("order_delivered_customer_date")
        )
        .withColumn(
            "order_estimated_delivery_date",
            F.to_timestamp("order_estimated_delivery_date")
        )
    )
    df = (
        df
        .withColumn(
            "delivery_days",
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_purchase_timestamp")
            )
        )
        .withColumn(
            "estimated_days",
            F.datediff(
                F.col("order_estimated_delivery_date"),
                F.col("order_purchase_timestamp")
            )
        )
        .withColumn(
            "delay_days",
            F.datediff(
                F.col("order_delivered_customer_date"),
                F.col("order_estimated_delivery_date")
            )
        )
        # late_delivery_flag is only set when BOTH dates exist.
        # Undelivered orders stay NULL — never "on time" by default.
        .withColumn(
            "late_delivery_flag",
            F.when(
                F.col("order_delivered_customer_date").isNull()
                | F.col("order_estimated_delivery_date").isNull(),
                None
            ).otherwise(
                F.col("order_delivered_customer_date")
                > F.col("order_estimated_delivery_date")
            )
        )
        .withColumn(
            "dq_missing_order_id",
            F.col("order_id").isNull()
        )
        .withColumn(
            "dq_missing_customer_id",
            F.col("customer_id").isNull()
        )
        .withColumn(
            "dq_carrier_before_purchase",
            F.col("order_delivered_carrier_date").isNotNull()
            & F.col("order_purchase_timestamp").isNotNull()
            & (F.col("order_delivered_carrier_date")
               < F.col("order_purchase_timestamp"))
        )
        .withColumn(
            "dq_delivered_before_carrier",
            F.col("order_delivered_customer_date").isNotNull()
            & F.col("order_delivered_carrier_date").isNotNull()
            & (F.col("order_delivered_customer_date")
               < F.col("order_delivered_carrier_date"))
        )
        .withColumn(
            "dq_missing_estimated_with_delivery",
            F.col("order_delivered_customer_date").isNotNull()
            & F.col("order_estimated_delivery_date").isNull()
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 10 — PRODUCTS TRANSFORMATION ====================
def transform_products(df):
    df = drop_bronze_metadata(df)
    integer_columns = [
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]
    df = df.withColumn(
        "product_id",
        clean_text("product_id")
    )
    df = df.withColumn(
        "product_category_name",
        clean_text("product_category_name")
    )
    for column_name in integer_columns:
        df = df.withColumn(
            column_name,
            F.col(column_name).cast("int")
        )
    df = (
        df
        # Original category is kept. The _clean column is the
        # reporting value: lower case, and "unknown" when missing.
        # Nothing is invented — a missing category stays visible
        # in dq_missing_category.
        .withColumn(
            "product_category_name_clean",
            F.when(
                F.col("product_category_name").isNull(),
                F.lit("unknown")
            ).otherwise(
                F.lower(F.col("product_category_name"))
            )
        )
        .withColumn(
            "dq_missing_product_id",
            F.col("product_id").isNull()
        )
        .withColumn(
            "dq_missing_category",
            F.col("product_category_name").isNull()
        )
        .withColumn(
            "dq_missing_name",
            F.col("product_name_lenght").isNull()
        )
        .withColumn(
            "dq_missing_description",
            F.col("product_description_lenght").isNull()
        )
        .withColumn(
            "dq_missing_photos",
            F.col("product_photos_qty").isNull()
        )
        .withColumn(
            "dq_product_incomplete",
            F.col("product_category_name").isNull()
            & F.col("product_name_lenght").isNull()
            & F.col("product_description_lenght").isNull()
            & F.col("product_photos_qty").isNull()
        )
        .withColumn(
            "dq_invalid_weight",
            F.col("product_weight_g").isNotNull()
            & (F.col("product_weight_g") <= 0)
        )
        .withColumn(
            "dq_invalid_dimensions",
            (F.col("product_length_cm").isNotNull()
             & (F.col("product_length_cm") <= 0))
            | (F.col("product_height_cm").isNotNull()
               & (F.col("product_height_cm") <= 0))
            | (F.col("product_width_cm").isNotNull()
               & (F.col("product_width_cm") <= 0))
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 11 — SELLERS TRANSFORMATION ====================
def transform_sellers(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn("seller_id", clean_text("seller_id"))
        .withColumn(
            "seller_zip_code_prefix",
            F.lpad(
                clean_text("seller_zip_code_prefix"),
                5,
                "0"
            )
        )
        .withColumn(
            "seller_city",
            normalize_city("seller_city")
        )
        .withColumn(
            "seller_state",
            F.upper(clean_text("seller_state"))
        )
        .withColumn(
            "dq_missing_seller_id",
            F.col("seller_id").isNull()
        )
        .withColumn(
            "dq_invalid_zip",
            F.col("seller_zip_code_prefix").isNull()
            | ~F.col("seller_zip_code_prefix").rlike("^[0-9]{5}$")
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 12 — CATEGORY TRANSLATION TRANSFORMATION ====================
def transform_category_translation(df):
    df = drop_bronze_metadata(df)
    df = (
        df
        .withColumn(
            "product_category_name",
            clean_text("product_category_name")
        )
        .withColumn(
            "product_category_name_english",
            F.lower(
                clean_text("product_category_name_english")
            )
        )
        .withColumn(
            "dq_missing_category_name",
            F.col("product_category_name").isNull()
        )
        .withColumn(
            "dq_missing_english_category",
            F.col("product_category_name_english").isNull()
        )
    )
    return add_silver_metadata(df)


# ==================== CELL 13 — EXECUTE ALL NINE TRANSFORMATIONS ====================
TRANSFORM_FUNCTIONS = {
    "customers": transform_customers,
    "geolocation": transform_geolocation,
    "order_items": transform_order_items,
    "order_payments": transform_order_payments,
    "order_reviews": transform_order_reviews,
    "orders": transform_orders,
    "products": transform_products,
    "sellers": transform_sellers,
    "category_translation": transform_category_translation
}

silver_dataframes = {}
transformation_log = []
failed_tables = []

for table_key, config in TABLES.items():
    print("\n" + "=" * 70)
    print("PROCESSING:", table_key)
    print("=" * 70)
    source_table = config["source"]
    target_table = config["target"]
    try:
        bronze_df = read_bronze_table(
            source_table,
            config["required"]
        )
        bronze_count = bronze_df.count()
        print("Bronze rows:", bronze_count)

        transformed_df = TRANSFORM_FUNCTIONS[table_key](bronze_df)
        rows_before_dedup = transformed_df.count()
        # Exact duplicates only: same values in EVERY column
        # (metadata included — identical data rows share the same
        # hash, run id and timestamp, so they still match).
        deduped_df = transformed_df.dropDuplicates()
        rows_after_dedup = deduped_df.count()
        exact_removed = rows_before_dedup - rows_after_dedup
        print("Rows before dedup:", rows_before_dedup)
        print("Rows after dedup:", rows_after_dedup)
        print("Exact duplicates removed:", exact_removed)

        # Full rebuild: overwrite the Silver table and its schema.
        # Use only in this rebuild workflow, not on downstream tables.
        (
            deduped_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        silver_count = spark.table(target_table).count()
        print("Silver rows saved:", silver_count)

        silver_dataframes[table_key] = deduped_df
        transformation_log.append((
            silver_run_id,
            source_table,
            target_table,
            int(bronze_count),
            int(rows_before_dedup),
            int(rows_after_dedup),
            int(exact_removed),
            int(silver_count),
            "SUCCESS",
            None,
            RUN_TIMESTAMP
        ))
    except Exception as error:
        error_message = str(error)[:2000]
        print("FAILED:", target_table, "-", error_message)
        failed_tables.append(target_table)
        transformation_log.append((
            silver_run_id,
            source_table,
            target_table,
            None,
            None,
            None,
            None,
            None,
            "FAILED",
            error_message,
            RUN_TIMESTAMP
        ))

print("\nTables processed:", len(TABLES))
print("Tables failed:", failed_tables if failed_tables else "none")
print("Log rows ready:", len(transformation_log))
print("NOTE: failures are NOT raised here — Cell 14 saves the log")
print("first, so the failure is kept as evidence. Cell 16 raises.")


# ==================== CELL 14 — SAVE TRANSFORMATION LOG ====================
log_schema = T.StructType([
    T.StructField("silver_run_id", T.StringType(), False),
    T.StructField("source_table", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("bronze_row_count", T.LongType(), True),
    T.StructField("rows_before_deduplication", T.LongType(), True),
    T.StructField("rows_after_deduplication", T.LongType(), True),
    T.StructField("exact_duplicates_removed", T.LongType(), True),
    T.StructField("silver_row_count", T.LongType(), True),
    T.StructField("status", T.StringType(), False),
    T.StructField("error_message", T.StringType(), True),
    T.StructField("processed_at", T.TimestampType(), False)
])

log_df = spark.createDataFrame(
    transformation_log,
    schema=log_schema
)

log_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("silver_transformation_log")

display(log_df)


# ==================== CELL 15 — SILVER DATA-QUALITY CHECKS ====================
# Complete version (fix F3). CRITICAL = the table cannot be trusted
# for its key (missing IDs). Everything else is WARNING: it stays
# visible, it does not block the run, and you must review it.
quality_results = []


def add_quality_check(
    table_name,
    check_name,
    issue_count,
    severity="WARNING"
):
    status = "PASS" if issue_count == 0 else (
        "FAIL" if severity == "CRITICAL" else "WARNING"
    )
    quality_results.append((
        silver_run_id,
        table_name,
        check_name,
        int(issue_count),
        severity,
        status,
        RUN_TIMESTAMP
    ))
    print(f"{table_name} | {check_name}: {issue_count} [{status}]")


def count_condition(df, condition):
    return df.filter(condition).count()


# Customers
if "customers" in silver_dataframes:
    df = silver_dataframes["customers"]
    add_quality_check("silver_customers", "missing_customer_id",
                      count_condition(df, F.col("dq_missing_customer_id") == True), "CRITICAL")
    add_quality_check("silver_customers", "missing_customer_unique_id",
                      count_condition(df, F.col("dq_missing_customer_unique_id") == True))
    add_quality_check("silver_customers", "duplicate_customer_id",
                      count_condition(df, F.col("dq_duplicate_customer_id") == True))
    add_quality_check("silver_customers", "invalid_zip",
                      count_condition(df, F.col("dq_invalid_zip") == True))

# Geolocation
if "geolocation" in silver_dataframes:
    df = silver_dataframes["geolocation"]
    add_quality_check("silver_geolocation", "invalid_latitude",
                      count_condition(df, F.col("dq_invalid_latitude") == True))
    add_quality_check("silver_geolocation", "invalid_longitude",
                      count_condition(df, F.col("dq_invalid_longitude") == True))
    add_quality_check("silver_geolocation", "missing_zip",
                      count_condition(df, F.col("dq_missing_zip") == True))

# Order items
if "order_items" in silver_dataframes:
    df = silver_dataframes["order_items"]
    add_quality_check("silver_order_items", "invalid_item_key",
                      count_condition(df, F.col("dq_invalid_item_key") == True), "CRITICAL")
    add_quality_check("silver_order_items", "negative_price",
                      count_condition(df, F.col("dq_negative_price") == True))
    add_quality_check("silver_order_items", "negative_freight",
                      count_condition(df, F.col("dq_negative_freight") == True))
    add_quality_check("silver_order_items", "missing_price",
                      count_condition(df, F.col("dq_missing_price") == True))
    add_quality_check("silver_order_items", "missing_product_id",
                      count_condition(df, F.col("dq_missing_product_id") == True))
    add_quality_check("silver_order_items", "missing_seller_id",
                      count_condition(df, F.col("dq_missing_seller_id") == True))

# Order payments
if "order_payments" in silver_dataframes:
    df = silver_dataframes["order_payments"]
    add_quality_check("silver_order_payments", "invalid_payment_key",
                      count_condition(df, F.col("dq_invalid_payment_key") == True), "CRITICAL")
    add_quality_check("silver_order_payments", "negative_payment",
                      count_condition(df, F.col("dq_negative_payment") == True))
    add_quality_check("silver_order_payments", "missing_payment_value",
                      count_condition(df, F.col("dq_missing_payment_value") == True))
    add_quality_check("silver_order_payments", "invalid_installments",
                      count_condition(df, F.col("dq_invalid_installments") == True))

# Order reviews
if "order_reviews" in silver_dataframes:
    df = silver_dataframes["order_reviews"]
    add_quality_check("silver_order_reviews", "missing_review_id",
                      count_condition(df, F.col("dq_missing_review_id") == True))
    add_quality_check("silver_order_reviews", "missing_order_id",
                      count_condition(df, F.col("dq_missing_order_id") == True))
    add_quality_check("silver_order_reviews", "invalid_score",
                      count_condition(df, F.col("dq_invalid_score") == True))
    add_quality_check("silver_order_reviews", "duplicate_review_id",
                      count_condition(df, F.col("dq_duplicate_review_id") == True))
    add_quality_check("silver_order_reviews", "answer_before_creation",
                      count_condition(df, F.col("dq_answer_before_creation") == True))

# Orders
if "orders" in silver_dataframes:
    df = silver_dataframes["orders"]
    add_quality_check("silver_orders", "missing_order_id",
                      count_condition(df, F.col("dq_missing_order_id") == True), "CRITICAL")
    add_quality_check("silver_orders", "missing_customer_id",
                      count_condition(df, F.col("dq_missing_customer_id") == True))
    add_quality_check("silver_orders", "carrier_before_purchase",
                      count_condition(df, F.col("dq_carrier_before_purchase") == True))
    add_quality_check("silver_orders", "delivered_before_carrier",
                      count_condition(df, F.col("dq_delivered_before_carrier") == True))
    add_quality_check("silver_orders", "missing_estimated_with_delivery",
                      count_condition(df, F.col("dq_missing_estimated_with_delivery") == True))

# Products
if "products" in silver_dataframes:
    df = silver_dataframes["products"]
    add_quality_check("silver_products", "missing_product_id",
                      count_condition(df, F.col("dq_missing_product_id") == True), "CRITICAL")
    add_quality_check("silver_products", "missing_category",
                      count_condition(df, F.col("dq_missing_category") == True))
    add_quality_check("silver_products", "product_incomplete",
                      count_condition(df, F.col("dq_product_incomplete") == True))
    add_quality_check("silver_products", "invalid_weight",
                      count_condition(df, F.col("dq_invalid_weight") == True))
    add_quality_check("silver_products", "invalid_dimensions",
                      count_condition(df, F.col("dq_invalid_dimensions") == True))

# Sellers
if "sellers" in silver_dataframes:
    df = silver_dataframes["sellers"]
    add_quality_check("silver_sellers", "missing_seller_id",
                      count_condition(df, F.col("dq_missing_seller_id") == True), "CRITICAL")
    add_quality_check("silver_sellers", "invalid_zip",
                      count_condition(df, F.col("dq_invalid_zip") == True))

# Category translation
if "category_translation" in silver_dataframes:
    df = silver_dataframes["category_translation"]
    add_quality_check("silver_category_translation", "missing_category_name",
                      count_condition(df, F.col("dq_missing_category_name") == True), "CRITICAL")
    add_quality_check("silver_category_translation", "missing_english_category",
                      count_condition(df, F.col("dq_missing_english_category") == True))

quality_schema = T.StructType([
    T.StructField("silver_run_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("check_name", T.StringType(), False),
    T.StructField("issue_count", T.LongType(), False),
    T.StructField("severity", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("checked_at", T.TimestampType(), False)
])

quality_df = spark.createDataFrame(
    quality_results,
    schema=quality_schema
)

quality_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_data_quality_results")

display(quality_df.orderBy("table_name", "check_name"))


# ==================== CELL 16 — FINAL TRANSFORMATION SUMMARY ====================
print("=" * 75)
print("PHASE 4 - SILVER TRANSFORMATION SUMMARY")
print("=" * 75)

summary_rows = []
missing_tables = []
for table_key, config in TABLES.items():
    target_table = config["target"]
    try:
        df = spark.table(target_table)
        summary_rows.append((
            target_table,
            df.count(),
            len(df.columns)
        ))
    except Exception as error:
        missing_tables.append(target_table)
        print("MISSING TABLE:", target_table, "-", str(error)[:300])
        summary_rows.append((target_table, 0, 0))

summary_schema = T.StructType([
    T.StructField("silver_table", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_count", T.IntegerType(), False)
])

summary_df = spark.createDataFrame(
    summary_rows,
    schema=summary_schema
)
display(summary_df.orderBy("silver_table"))

print("Silver run ID:", silver_run_id)
print("Silver tables created:", len(summary_rows) - len(missing_tables))
print("Silver tables missing:", missing_tables if missing_tables else "none")

# Reload quality results from the saved table (fix F3: quality_df
# is defined in Cell 15, but re-reading proves what was saved).
quality_df = spark.table("silver_data_quality_results")
failed_checks = quality_df.filter(
    F.col("status") == "FAIL").count()
warning_checks = quality_df.filter(
    F.col("status") == "WARNING").count()
print("Critical failed checks:", failed_checks)
print("Warning checks:", warning_checks)

log_check_df = spark.table("silver_transformation_log")
failed_log_rows = log_check_df.filter(
    (F.col("silver_run_id") == silver_run_id)
    & (F.col("status") == "FAILED")
).count()
print("Failed tables in this run's log:", failed_log_rows)

if failed_tables or missing_tables or failed_log_rows > 0:
    raise ValueError(
        "Silver transformation completed with failed tables: "
        f"{failed_tables or missing_tables}. "
        "Investigate the transformation log before declaring Phase 4 complete."
    )

if failed_checks > 0:
    raise ValueError(
        "Silver transformation completed, but critical data-quality "
        "checks failed. Investigate before declaring Phase 4 complete."
    )

print("TRANSFORMATION AND CRITICAL QUALITY CHECKS COMPLETED.")
print("Warnings above are findings to review, not failures.")
print("Next: run NB_Olist_Silver_Validation, then paste the")
print("summary + quality results here for review.")
