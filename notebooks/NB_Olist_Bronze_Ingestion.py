# ============================================================
# NB_Olist_Bronze_Ingestion
# Microsoft Fabric / PySpark / Delta Lake
# ------------------------------------------------------------
# HOW TO USE IN FABRIC:
#   Cell 1 = the PARAMETERS cell below. Mark it as the Parameter
#            cell from the notebook toolbar.
#   Cell 2 = the ingestion engine. Paste it as the second cell.
#   Attach LH_Olist_Commerce as the default Lakehouse.
#   Run with load_mode = "full" for the first load.
# ============================================================

# ==================== CELL 1 - PARAMETERS ====================
# Mark this cell as the notebook Parameter cell.
source_folder = "Files/bronze_source"
load_mode = "full"
batch_id = ""


# ==================== CELL 2 - INGESTION ENGINE ====================
# OLIST BRONZE INGESTION ENGINE
# Microsoft Fabric / PySpark / Delta Lake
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
# 2. TABLE CONFIG (metadata-driven)
#    required_columns = the data contract for each file.
#    incremental_supported = False for geolocation and reviews:
#    geolocation has no unique key, reviews review_id is not unique
#    (Phase 2 audit: 1,603 rows share a review_id).
# ------------------------------------------------------------
TABLE_CONFIG = [
    {
        "source_file": "olist_customers_dataset.csv",
        "target_table": "bronze_customers",
        "required_columns": ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
        "primary_keys": ["customer_id"],
        "incremental_supported": True,
    },
    {
        "source_file": "olist_geolocation_dataset.csv",
        "target_table": "bronze_geolocation",
        "required_columns": ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city", "geolocation_state"],
        "primary_keys": [],
        "incremental_supported": False,
    },
    {
        "source_file": "olist_order_items_dataset.csv",
        "target_table": "bronze_order_items",
        "required_columns": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
        "primary_keys": ["order_id", "order_item_id"],
        "incremental_supported": True,
    },
    {
        "source_file": "olist_order_payments_dataset.csv",
        "target_table": "bronze_order_payments",
        "required_columns": ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
        "primary_keys": ["order_id", "payment_sequential"],
        "incremental_supported": True,
    },
    {
        "source_file": "olist_order_reviews_dataset.csv",
        "target_table": "bronze_order_reviews",
        "required_columns": ["review_id", "order_id", "review_score", "review_comment_title", "review_comment_message", "review_creation_date", "review_answer_timestamp"],
        "primary_keys": [],
        "incremental_supported": False,
    },
    {
        "source_file": "olist_orders_dataset.csv",
        "target_table": "bronze_orders",
        "required_columns": ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
        "primary_keys": ["order_id"],
        "incremental_supported": True,
    },
    {
        "source_file": "olist_products_dataset.csv",
        "target_table": "bronze_products",
        "required_columns": ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
        "primary_keys": ["product_id"],
        "incremental_supported": True,
    },
    {
        "source_file": "olist_sellers_dataset.csv",
        "target_table": "bronze_sellers",
        "required_columns": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        "primary_keys": ["seller_id"],
        "incremental_supported": True,
    },
    {
        "source_file": "product_category_name_translation.csv",
        "target_table": "bronze_category_translation",
        "required_columns": ["product_category_name", "product_category_name_english"],
        "primary_keys": ["product_category_name"],
        "incremental_supported": True,
    },
]

# ------------------------------------------------------------
# 3. CONFIG TABLE (bronze_ingestion_config)
#    Stores the contract: source file, target table, strategy,
#    keys, and required columns for every dataset.
# ------------------------------------------------------------
config_rows = [
    (
        item["source_file"],
        item["target_table"],
        item.get("enabled", True),
        ("upsert" if item["incremental_supported"] else "full_snapshot"),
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
config_df = spark.createDataFrame(config_rows, schema=config_schema)
config_df.write \
    .format("delta") \
    .option("overwriteSchema", "true") \
    .mode("overwrite") \
    .saveAsTable("bronze_ingestion_config")
print("Config table written: bronze_ingestion_config (9 records)")

# ------------------------------------------------------------
# 4. INGESTION LOOP
#    Reads each CSV as strings (no cleaning in Bronze),
#    checks required columns, logs unexpected columns,
#    adds ingestion_timestamp / ingestion_batch_id / source_file,
#    writes the Delta table, logs the result.
# ------------------------------------------------------------
log_schema = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("source_file", T.StringType(), False),
    T.StructField("target_table", T.StringType(), False),
    T.StructField("load_mode", T.StringType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("source_rows", T.LongType(), True),
    T.StructField("target_rows", T.LongType(), True),
    T.StructField("missing_columns", T.StringType(), True),
    T.StructField("unexpected_columns", T.StringType(), True),
    T.StructField("error_message", T.StringType(), True),
    T.StructField("started_utc", T.StringType(), False),
    T.StructField("finished_utc", T.StringType(), False),
])

log_rows = []
for item in TABLE_CONFIG:
    source_file = item["source_file"]
    target_table = item["target_table"]
    required = item["required_columns"]
    observed_columns = []  # reset every file, so a failed file never shows the previous file's columns
    source_rows = None
    target_rows = None
    table_started = datetime.now(timezone.utc).isoformat()
    try:
        source_path = f"{source_folder}/{source_file}"
        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("multiLine", "true")
            .load(source_path)
        )
        observed_columns = df.columns
        source_rows = df.count()
        missing = [c for c in required if c not in observed_columns]
        unexpected = [c for c in observed_columns if c not in required]
        if missing:
            raise ValueError(f"Missing required columns: {missing}")
        df = (
            df
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .withColumn("ingestion_batch_id", F.lit(batch_id))
            .withColumn("source_file", F.lit(source_file))
        )
        if load_mode == "full" or not item["incremental_supported"]:
            df.write \
                .format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .saveAsTable(target_table)
        else:
            # Upsert via Delta MERGE (only for future delta extracts,
            # never by rerunning the original full CSV files).
            if DeltaTable.isDeltaTable(spark, target_table):
                target = DeltaTable.forName(spark, target_table)
                keys = item["primary_keys"]
                condition = " AND ".join([f"t.{k} = s.{k}" for k in keys])
                (target.alias("t")
                 .merge(df.alias("s"), condition)
                 .whenMatchedUpdateAll()
                 .whenNotMatchedInsertAll()
                 .execute())
            else:
                df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        target_rows = spark.table(target_table).count()
        log_rows.append((
            batch_id, source_file, target_table, load_mode, "SUCCESS",
            source_rows, target_rows, "", ",".join(unexpected), None,
            table_started, datetime.now(timezone.utc).isoformat(),
        ))
        print(f"OK {source_file} -> {target_table}: {source_rows} rows")
    except Exception as exc:
        log_rows.append((
            batch_id, source_file, target_table, load_mode, "FAILED",
            source_rows, target_rows, "", ",".join(observed_columns), str(exc),
            table_started, datetime.now(timezone.utc).isoformat(),
        ))
        print(f"FAILED {source_file}: {exc}")

# ------------------------------------------------------------
# 5. LOG TABLE (bronze_ingestion_log)
# ------------------------------------------------------------
log_df = spark.createDataFrame(log_rows, schema=log_schema)
log_df.write.format("delta").mode("append").saveAsTable("bronze_ingestion_log")

success = sum(1 for r in log_rows if r[4] == "SUCCESS")
print(f"\nDONE. Successful tables: {success} / {len(log_rows)}")
print("Log written to bronze_ingestion_log")
