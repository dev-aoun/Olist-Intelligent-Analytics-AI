# ============================================================
# NB_Olist_Bronze_Ingestion — FIXED (2 changes only)
# Change 1: Cell 1 parameters added (fixes 'load_mode' not defined)
# Change 2: observed_columns = [] before try: in the loop
# (config fix for required_columns + overwriteSchema already in)
# ============================================================

# ==================== CELL 1 — PARAMETERS ====================
# Paste into cell 1. Mark this cell as the Parameter cell.
source_folder = "Files/bronze_source"
load_mode = "full"
batch_id = ""


# ==================== CELL 2 — ENGINE ====================
# OLIST BRONZE INGESTION ENGINE
# Microsoft Fabric / PySpark / Delta Lake
# ============================================================

from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql import types as T
import json
import uuid

# ------------------------------------------------------------
# 1. RUN CONFIGURATION
# ------------------------------------------------------------

VALID_MODES = {"full", "upsert"}

load_mode = str(load_mode).strip().lower()
source_folder = str(source_folder).strip().rstrip("/")

if load_mode not in VALID_MODES:
    raise ValueError(
        f"Invalid load_mode: {load_mode}. "
        f"Allowed modes: {VALID_MODES}"
    )

if not batch_id:
    batch_id = str(uuid.uuid4())

started_utc = datetime.now(timezone.utc).isoformat()

print("BATCH ID:", batch_id)
print("LOAD MODE:", load_mode)
print("SOURCE FOLDER:", source_folder)

# ------------------------------------------------------------
# 2. METADATA-DRIVEN SOURCE CONFIGURATION
# ------------------------------------------------------------

TABLE_CONFIG = [
    {
        "source_file": "olist_customers_dataset.csv",
        "target_table": "bronze_customers",
        "primary_keys": ["customer_id"],
        "incremental_supported": True,
        "required_columns": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
    },
    {
        "source_file": "olist_geolocation_dataset.csv",
        "target_table": "bronze_geolocation",
        "primary_keys": [],
        "incremental_supported": False,
        "required_columns": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
    },
    {
        "source_file": "olist_order_items_dataset.csv",
        "target_table": "bronze_order_items",
        "primary_keys": ["order_id", "order_item_id"],
        "incremental_supported": True,
        "required_columns": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
    },
    {
        "source_file": "olist_order_payments_dataset.csv",
        "target_table": "bronze_order_payments",
        "primary_keys": ["order_id", "payment_sequential"],
        "incremental_supported": True,
        "required_columns": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
    },
    {
        "source_file": "olist_order_reviews_dataset.csv",
        "target_table": "bronze_order_reviews",
        "primary_keys": [],
        "incremental_supported": False,
        "required_columns": [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
    },
    {
        "source_file": "olist_orders_dataset.csv",
        "target_table": "bronze_orders",
        "primary_keys": ["order_id"],
        "incremental_supported": True,
        "required_columns": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    },
    {
        "source_file": "olist_products_dataset.csv",
        "target_table": "bronze_products",
        "primary_keys": ["product_id"],
        "incremental_supported": True,
        "required_columns": [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
    },
    {
        "source_file": "olist_sellers_dataset.csv",
        "target_table": "bronze_sellers",
        "primary_keys": ["seller_id"],
        "incremental_supported": True,
        "required_columns": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
    },
    {
        "source_file": "product_category_name_translation.csv",
        "target_table": "bronze_category_translation",
        "primary_keys": ["product_category_name"],
        "incremental_supported": True,
        "required_columns": [
            "product_category_name",
            "product_category_name_english",
        ],
    },
]

if len(TABLE_CONFIG) != 9:
    raise RuntimeError("Expected exactly nine source configurations.")

# ------------------------------------------------------------
# 3. CREATE INGESTION CONFIGURATION TABLE
# ------------------------------------------------------------

config_rows = [
    (
        item["source_file"],
        item["target_table"],
        item.get("enabled", True),
        (
            "upsert" if item["incremental_supported"]
            else "full_snapshot"
        ),
        ",".join(item["primary_keys"]),
        item["incremental_supported"],
        json.dumps(item["required_columns"]),
    )
    for item in TABLE_CONFIG
]

config_schema = T.StructType([
    T.StructField("source_file", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("enabled", T.BooleanType(), False),
    T.StructField("load_strategy", T.StringType(), False),
    T.StructField("primary_keys", T.StringType(), True),
    T.StructField("incremental_supported", T.BooleanType(), False),
    T.StructField("required_columns", T.StringType(), False),
])

config_df = spark.createDataFrame(
    config_rows,
    schema=config_schema
)

config_df.write \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("bronze_ingestion_config")

print("Ingestion configuration table created.")

# ------------------------------------------------------------
# 4. INGESTION AUDIT SCHEMA
# ------------------------------------------------------------

audit_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("source_file", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("load_mode", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("source_rows", T.StringType(), True),
    T.StructField("target_rows", T.StringType(), True),
    T.StructField("source_columns", T.StringType(), True),
    T.StructField("missing_columns", T.StringType(), True),
    T.StructField("unexpected_columns", T.StringType(), True),
    T.StructField("started_utc", T.StringType(), False),
    T.StructField("finished_utc", T.StringType(), False),
    T.StructField("error_message", T.StringType(), True),
])

audit_rows = []
errors = []

# ------------------------------------------------------------
# 5. PROCESS EACH SOURCE USING METADATA
# ------------------------------------------------------------

for config in TABLE_CONFIG:

    if not config.get("enabled", True):
        continue

    filename = config["source_file"]
    target_table = config["target_table"]
    primary_keys = config["primary_keys"]

    file_path = f"{source_folder}/{filename}"
    table_started = datetime.now(timezone.utc).isoformat()

    source_rows = None
    target_rows = None
    missing_columns = []
    unexpected_columns = []
    observed_columns = []  # CHANGE 2: reset every file, so a failed file never logs the previous file's columns

    print("\n--------------------------------------")
    print("SOURCE:", filename)
    print("TARGET:", target_table)
    print("--------------------------------------")

    try:
        # Read source while preserving original values as strings.
        source_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("multiLine", "true")
            .option("escape", '"')
            .option("mode", "FAILFAST")
            .load(file_path)
        )

        observed_columns = source_df.columns
        required_columns = config["required_columns"]

        missing_columns = sorted(
            set(required_columns) - set(observed_columns)
        )

        unexpected_columns = sorted(
            set(observed_columns) - set(required_columns)
        )

        # Required source fields must exist.
        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}"
            )

        source_rows = source_df.count()

        if source_rows == 0:
            raise ValueError("Source file contains zero rows.")

        # Add technical ingestion metadata.
        bronze_df = (
            source_df
            .withColumn("source_file", F.lit(filename))
            .withColumn(
                "ingestion_timestamp",
                F.current_timestamp()
            )
            .withColumn(
                "ingestion_batch_id",
                F.lit(batch_id)
            )
        )

        # ----------------------------------------------------
        # FULL SNAPSHOT LOAD
        # ----------------------------------------------------

        if load_mode == "full":

            (
                bronze_df.write
                .format("delta")
                .option("mergeSchema", "true")
                .mode("overwrite")
                .saveAsTable(target_table)
            )

        # ----------------------------------------------------
        # INCREMENTAL UPSERT
        # ----------------------------------------------------

        elif load_mode == "upsert":

            if not config["incremental_supported"]:
                raise ValueError(
                    "Upsert is disabled for this source because "
                    "a reliable unique key has not been established."
                )

            if not primary_keys:
                raise ValueError(
                    "No primary keys configured for upsert."
                )

            # Prevent ambiguous MERGE results.
            duplicate_source_keys = (
                bronze_df
                .groupBy(*primary_keys)
                .count()
                .filter(F.col("count") > 1)
                .limit(1)
                .count()
            )

            if duplicate_source_keys:
                raise ValueError(
                    f"Duplicate source keys detected: {primary_keys}"
                )

            if not spark.catalog.tableExists(target_table):

                (
                    bronze_df.write
                    .format("delta")
                    .option("mergeSchema", "true")
                    .mode("overwrite")
                    .saveAsTable(target_table)
                )

            else:

                # Enable controlled schema evolution for Delta MERGE.
                spark.conf.set(
                    "spark.databricks.delta.schema.autoMerge.enabled",
                    "true"
                )

                condition = " AND ".join([
                    f"t.`{key}` = s.`{key}`"
                    for key in primary_keys
                ])

                target_delta = DeltaTable.forName(
                    spark,
                    target_table
                )

                (
                    target_delta.alias("t")
                    .merge(
                        bronze_df.alias("s"),
                        condition
                    )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )

        target_rows = spark.table(target_table).count()

        print("SOURCE ROWS:", source_rows)
        print("TARGET ROWS:", target_rows)
        print("MISSING COLUMNS:", missing_columns)
        print("UNEXPECTED COLUMNS:", unexpected_columns)

        audit_rows.append((
            batch_id,
            filename,
            target_table,
            load_mode,
            "SUCCESS",
            str(source_rows),
            str(target_rows),
            json.dumps(observed_columns),
            json.dumps(missing_columns),
            json.dumps(unexpected_columns),
            table_started,
            datetime.now(timezone.utc).isoformat(),
            None,
        ))

    except Exception as exc:

        error_message = str(exc)[:4000]
        errors.append(f"{filename}: {error_message}")

        print("FAILED:", error_message)

        audit_rows.append((
            batch_id,
            filename,
            target_table,
            load_mode,
            "FAILED",
            str(source_rows) if source_rows is not None else None,
            str(target_rows) if target_rows is not None else None,
            json.dumps(observed_columns),
            json.dumps(missing_columns),
            json.dumps(unexpected_columns),
            table_started,
            datetime.now(timezone.utc).isoformat(),
            error_message,
        ))

# ------------------------------------------------------------
# 6. WRITE INGESTION AUDIT LOG
# ------------------------------------------------------------

if audit_rows:

    audit_df = spark.createDataFrame(
        audit_rows,
        schema=audit_schema
    )

    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable("bronze_ingestion_log")
    )

# ------------------------------------------------------------
# 7. FINAL VALIDATION
# ------------------------------------------------------------

print("\n========== BRONZE INGESTION SUMMARY ==========")

successful = sum(
    1 for row in audit_rows if row[4] == "SUCCESS"
)

failed = sum(
    1 for row in audit_rows if row[4] == "FAILED"
)

print("BATCH ID:", batch_id)
print("SUCCESSFUL TABLES:", successful)
print("FAILED TABLES:", failed)

spark.sql("SHOW TABLES").show(truncate=False)

if errors:
    raise RuntimeError(
        "Bronze ingestion completed with errors:\n"
        + "\n".join(errors)
    )

if successful != 9:
    raise RuntimeError(
        f"Expected 9 successful tables, got {successful}."
    )

print("\nSUCCESS: All nine Bronze tables were ingested.")
