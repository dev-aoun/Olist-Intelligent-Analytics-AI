# ============================================================
# NB_Olist_Incremental_QA
# Tests the Delta MERGE upsert on a SEPARATE QA table.
# Does NOT touch the real Bronze tables.
# Attach LH_Olist_Commerce.
# Expected: INITIAL 100, FINAL 101, UPDATED 1, INSERTED 1.
# ============================================================
from delta.tables import DeltaTable
from pyspark.sql import functions as F

QA_TABLE = "qa_incremental_orders"

# --------------------------------------------------
# 1. BASE: 100 rows copied from bronze_orders
# --------------------------------------------------
base_df = spark.table("bronze_orders").limit(100)
base_df.write.format("delta").mode("overwrite").saveAsTable(QA_TABLE)
base_count = spark.table(QA_TABLE).count()
ids = [
    r["order_id"]
    for r in spark.table(QA_TABLE).select("order_id").limit(2).collect()
]
first_id, second_id = ids[0], ids[1]

# --------------------------------------------------
# 2. DELTA: same 100 rows, one status changed (update),
#    one order_id changed to a new id (insert)
# --------------------------------------------------
delta_df = (
    spark.table(QA_TABLE)
    .withColumn(
        "order_status",
        F.when(
            F.col("order_id") == first_id,
            F.lit("__QA_UPDATED__")
        ).otherwise(F.col("order_status"))
    )
    .withColumn(
        "order_id",
        F.when(
            F.col("order_id") == second_id,
            F.lit("__QA_INSERTED_ORDER__")
        ).otherwise(F.col("order_id"))
    )
    .withColumn("ingestion_batch_id", F.lit("QA_INCREMENTAL_BATCH"))
    .withColumn("ingestion_timestamp", F.current_timestamp())
)

# --------------------------------------------------
# 3. MERGE
# --------------------------------------------------
target = DeltaTable.forName(spark, QA_TABLE)
(
    target.alias("t")
    .merge(delta_df.alias("s"), "t.order_id = s.order_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# --------------------------------------------------
# 4. VALIDATE
# --------------------------------------------------
result = spark.table(QA_TABLE)
final_count = result.count()
updated_count = result.filter(
    F.col("order_status") == "__QA_UPDATED__"
).count()
inserted_count = result.filter(
    F.col("order_id") == "__QA_INSERTED_ORDER__"
).count()

print("INITIAL ROWS:", base_count)
print("FINAL ROWS:", final_count)
print("UPDATED RECORDS:", updated_count)
print("INSERTED RECORDS:", inserted_count)

assert final_count == base_count + 1
assert updated_count == 1
assert inserted_count == 1
print("\nSUCCESS: Incremental MERGE QA passed.")

# Optional cleanup after capturing the evidence:
# DROP TABLE IF EXISTS qa_incremental_orders;
