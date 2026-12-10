# ============================================================
# NB_Olist_Silver_Validation — Phase 4 Silver Layer
# Microsoft Fabric / PySpark / Delta Lake
# ------------------------------------------------------------
# COMPLETE FILE — the Phase 4 plan pasted on 2026-12-03 had
# this notebook cut off too (Cell 2 ended mid-check, Cell 3
# ended mid-schema, Cell 5 used a quality_df that was never
# loaded). This file is the full, finished version.
#
# HOW TO USE IT IN FABRIC:
#   1. New item -> Notebook, name it NB_Olist_Silver_Validation
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Paste ONE cell at a time (each "# CELL N" block is one cell)
#   4. Run it ONLY after NB_Olist_Silver_Transformations has run
#      successfully. It only reads tables — it changes nothing
#      except writing its own results table.
#
# WHAT IT CHECKS (easy words):
#   - All 9 Silver tables exist, with the 3 technical columns
#     (silver_run_id, silver_processed_at, silver_record_hash)
#   - Silver rows are never MORE than Bronze rows
#   - No Silver table is empty while Bronze has data
#   - The two audit tables exist (transformation log + quality results)
#   - No CRITICAL quality check failed
#
# A PASS here is structural only. It does NOT mean every record
# is perfect. WARNING-level issues (missing categories, repeated
# review IDs, impossible dates) stay visible and must be reviewed.
# ============================================================


# ==================== CELL 1 — IMPORTS AND TABLE CONFIGURATION ====================
from pyspark.sql import functions as F
from pyspark.sql import types as T
from datetime import datetime, timezone

validation_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)

TABLES_TO_VALIDATE = {
    "bronze_customers": "silver_customers",
    "bronze_geolocation": "silver_geolocation",
    "bronze_order_items": "silver_order_items",
    "bronze_order_payments": "silver_order_payments",
    "bronze_order_reviews": "silver_order_reviews",
    "bronze_orders": "silver_orders",
    "bronze_products": "silver_products",
    "bronze_sellers": "silver_sellers",
    "bronze_category_translation": "silver_category_translation"
}

TECHNICAL_COLUMNS = [
    "silver_run_id",
    "silver_processed_at",
    "silver_record_hash"
]

validation_results = []


# ==================== CELL 2 — VALIDATE THE NINE SILVER TABLES ====================
for bronze_table, silver_table in TABLES_TO_VALIDATE.items():
    print("\nChecking:", silver_table)
    try:
        bronze_df = spark.table(bronze_table)
        silver_df = spark.table(silver_table)
        bronze_count = bronze_df.count()
        silver_count = silver_df.count()

        missing_metadata = [
            c for c in TECHNICAL_COLUMNS
            if c not in silver_df.columns
        ]
        if missing_metadata:
            raise ValueError(
                f"Missing technical columns: {missing_metadata}"
            )

        if silver_count > bronze_count:
            raise ValueError(
                "Silver row count exceeds Bronze row count."
            )

        if silver_count == 0 and bronze_count > 0:
            raise ValueError(
                "Silver table is empty while Bronze contains data."
            )

        rows_removed = bronze_count - silver_count
        print(f"  Bronze: {bronze_count} | Silver: {silver_count} "
              f"| Removed: {rows_removed} | PASS")
        validation_results.append((
            bronze_table,
            silver_table,
            int(bronze_count),
            int(silver_count),
            int(rows_removed),
            "PASS",
            None,
            validation_timestamp
        ))
    except Exception as error:
        error_message = str(error)[:2000]
        print("  FAIL:", error_message)
        # Counts are unknown when the check itself failed.
        # Try to record Bronze rows for context, else leave null.
        try:
            bronze_count = spark.table(bronze_table).count()
        except Exception:
            bronze_count = None
        try:
            silver_count = spark.table(silver_table).count()
        except Exception:
            silver_count = None
        rows_removed = None
        if bronze_count is not None and silver_count is not None:
            rows_removed = bronze_count - silver_count
        validation_results.append((
            bronze_table,
            silver_table,
            bronze_count,
            silver_count,
            rows_removed,
            "FAIL",
            error_message,
            validation_timestamp
        ))

print("\nTable validation done:",
      sum(1 for r in validation_results if r[5] == "PASS"), "PASS,",
      sum(1 for r in validation_results if r[5] == "FAIL"), "FAIL")


# ==================== CELL 3 — VALIDATE THE QUALITY AND TRANSFORMATION LOGS ====================
required_audit_tables = [
    "silver_transformation_log",
    "silver_data_quality_results"
]

audit_table_results = []

for table_name in required_audit_tables:
    try:
        df = spark.table(table_name)
        row_count = df.count()
        print(f"Audit table {table_name}: {row_count} rows | PASS")
        audit_table_results.append((
            table_name,
            int(row_count),
            "PASS",
            None
        ))
    except Exception as error:
        error_message = str(error)[:2000]
        print(f"Audit table {table_name}: FAIL — {error_message}")
        audit_table_results.append((
            table_name,
            0,
            "FAIL",
            error_message
        ))

audit_schema = T.StructType([
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("error_message", T.StringType(), True)
])

audit_validation_df = spark.createDataFrame(
    audit_table_results,
    schema=audit_schema
)

display(audit_validation_df)


# ==================== CELL 4 — SAVE SILVER VALIDATION RESULTS ====================
validation_schema = T.StructType([
    T.StructField("bronze_table", T.StringType(), False),
    T.StructField("silver_table", T.StringType(), False),
    T.StructField("bronze_row_count", T.LongType(), True),
    T.StructField("silver_row_count", T.LongType(), True),
    T.StructField("rows_removed", T.LongType(), True),
    T.StructField("status", T.StringType(), False),
    T.StructField("error_message", T.StringType(), True),
    T.StructField("validated_at", T.TimestampType(), False)
])

validation_df = spark.createDataFrame(
    validation_results,
    schema=validation_schema
)

validation_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_validation_results")

display(validation_df)


# ==================== CELL 5 — FINAL VALIDATION STATUS ====================
failed_tables = validation_df.filter(
    F.col("status") == "FAIL").count()
failed_audit_tables = audit_validation_df.filter(
    F.col("status") == "FAIL").count()

# Quality results are read from the saved table, not assumed.
quality_df = spark.table("silver_data_quality_results")
critical_quality_failures = quality_df.filter(
    F.col("status") == "FAIL").count()
warning_quality_checks = quality_df.filter(
    F.col("status") == "WARNING").count()

print("=" * 70)
print("PHASE 4 - FINAL VALIDATION")
print("=" * 70)
print("Silver tables expected:", len(TABLES_TO_VALIDATE))
print("Silver tables failed:", failed_tables)
print("Audit tables failed:", failed_audit_tables)
print("Critical quality failures:", critical_quality_failures)
print("Warning quality checks:", warning_quality_checks)
print("Validated at (UTC):", validation_timestamp)

if (
    failed_tables > 0
    or failed_audit_tables > 0
    or critical_quality_failures > 0
):
    raise ValueError(
        "Phase 4 validation failed. Review validation and quality tables."
    )

print("SUCCESS: Phase 4 validation passed.")
print("Warnings above are findings to review, not failures.")
print("Next: build PL_Olist_Silver_Transformation (transformation")
print("notebook first, validation second, on success only), run")
print("it, take the 8 evidence screenshots, and paste the")
print("pipeline run ID + validation output here for review.")
