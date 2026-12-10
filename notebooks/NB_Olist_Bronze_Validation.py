# ============================================================
# NB_Olist_Bronze_Validation
# Run AFTER the pipeline succeeds. Attach LH_Olist_Commerce.
# Checks: all 9 Bronze tables exist, row counts match the source
# CSVs, and the ingestion columns are present.
# Saves the report to bronze_validation_results.
# ============================================================
from pyspark.sql import functions as F

SOURCE_FOLDER = "Files/bronze_source"
TABLES = [
    ("olist_customers_dataset.csv", "bronze_customers"),
    ("olist_geolocation_dataset.csv", "bronze_geolocation"),
    ("olist_order_items_dataset.csv", "bronze_order_items"),
    ("olist_order_payments_dataset.csv", "bronze_order_payments"),
    ("olist_order_reviews_dataset.csv", "bronze_order_reviews"),
    ("olist_orders_dataset.csv", "bronze_orders"),
    ("olist_products_dataset.csv", "bronze_products"),
    ("olist_sellers_dataset.csv", "bronze_sellers"),
    ("product_category_name_translation.csv", "bronze_category_translation"),
]

results = []
for filename, table_name in TABLES:
    source_path = f"{SOURCE_FOLDER}/{filename}"
    source_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .load(source_path)
    )
    source_rows = source_df.count()
    target_df = spark.table(table_name)
    target_rows = target_df.count()
    has_meta = all(
        c in target_df.columns
        for c in ["ingestion_timestamp", "ingestion_batch_id", "source_file"]
    )
    status = "PASS" if (source_rows == target_rows and has_meta) else "FAIL"
    results.append({
        "source_file": filename,
        "target_table": table_name,
        "source_rows": source_rows,
        "target_rows": target_rows,
        "has_ingestion_columns": has_meta,
        "status": status,
    })

result_df = spark.createDataFrame(results)
result_df.show(truncate=False)
result_df.write.format("delta").mode("overwrite").saveAsTable("bronze_validation_results")

passed = sum(1 for r in results if r["status"] == "PASS")
print(f"\nPASS: {passed} / {len(results)} tables")
