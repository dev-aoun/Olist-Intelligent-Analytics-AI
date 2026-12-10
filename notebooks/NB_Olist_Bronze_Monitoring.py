# ============================================================
# NB_Olist_Bronze_Monitoring
# Dataset-level ingestion health, from bronze_ingestion_log.
# Run AFTER ingestion. Attach LH_Olist_Commerce.
# (Pipeline-level health lives in the Fabric Monitoring hub
#  and the pipeline run history.)
# ============================================================
from pyspark.sql import functions as F

logs = spark.table("bronze_ingestion_log")

# --------------------------------------------------
# 1. LATEST INGESTION BATCH
# --------------------------------------------------
latest_batch = (
    logs
    .groupBy("batch_id")
    .agg(
        F.max("started_utc").alias("latest_start"),
        F.count("*").alias("dataset_count"),
        F.sum(
            F.when(F.col("status") == "SUCCESS", 1)
            .otherwise(0)
        ).alias("successful_count"),
        F.sum(
            F.when(F.col("status") == "FAILED", 1)
            .otherwise(0)
        ).alias("failed_count"),
    )
    .orderBy(F.col("latest_start").desc())
)
latest_batch.show(20, truncate=False)

# --------------------------------------------------
# 2. DATASET-LEVEL HISTORY
# --------------------------------------------------
dataset_history = (
    logs
    .groupBy("target_table")
    .agg(
        F.count("*").alias("runs"),
        F.sum(
            F.when(F.col("status") == "SUCCESS", 1)
            .otherwise(0)
        ).alias("success_runs"),
        F.max("target_rows").alias("latest_target_rows"),
        F.max("started_utc").alias("last_run"),
    )
    .orderBy("target_table")
)
dataset_history.show(50, truncate=False)

# --------------------------------------------------
# 3. FAILURES AND SCHEMA DRIFT (if any)
# --------------------------------------------------
issues = (
    logs
    .filter(
        (F.col("status") == "FAILED")
        | (F.col("unexpected_columns") != "")
    )
    .select(
        "batch_id", "source_file", "target_table", "status",
        "missing_columns", "unexpected_columns", "error_message",
    )
    .orderBy(F.col("batch_id").desc())
)
issues.show(50, truncate=False)
print("Monitoring check done.")
