# ============================================================
# PHASE 5 - GOLD VALIDATION NOTEBOOK
# NB_Olist_Gold_Validation
# ============================================================
# This is a separate validation run. It checks that the Gold
# model has persisted correctly, not merely that the previous
# notebook printed a success message.
#
# FIXES vs the pasted ChatGPT plan (code was truncated mid-cell):
#   F1. Cell 2 (existence/rows), Cell 3 (grain), Cell 4 (FK),
#       Cell 5 (dates), Cell 6 (save + display) completed.
#   F2. Cell 6 replaces gold_validation_results with the
#       independent validation results. That is intentional:
#       the modeling notebook writes its first set of checks,
#       and this notebook refreshes them.
#
# How to run:
#   1. New item -> Notebook, name it NB_Olist_Gold_Validation
#   2. Attach LH_Olist_Commerce as the default Lakehouse
#   3. Run AFTER NB_Olist_Gold_Modeling succeeds
#   4. Paste the outputs back here.
# ============================================================

# ============================================================
# Cell 1 - Imports and configuration
# ============================================================
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T

validation_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)

GOLD_TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_orders",
    "fact_order_items",
    "fact_order_payments",
    "fact_order_reviews"]

# Each row: (table_name, check_name, row_count, issue_count,
#            status, details)
validation_results = []

# ============================================================
# Cell 2 - Validate table existence and row counts
# ============================================================
for table_name in GOLD_TABLES:
    try:
        if not spark.catalog.tableExists(table_name):
            raise ValueError("Gold table does not exist.")
        df = spark.table(table_name)
        row_count = df.count()
        if row_count == 0:
            raise ValueError("Gold table is empty.")
        validation_results.append((
            table_name,
            "Table exists and contains data",
            row_count,
            0,
            "PASS",
            None
        ))
        print(
            table_name,
            "| rows:", row_count,
            "| PASS"
        )
    except Exception as error:
        validation_results.append((
            table_name,
            "Table exists and contains data",
            0,
            1,
            "FAIL",
            str(error)[:2000]
        ))
        print(
            table_name,
            "| FAIL -",
            error
        )

# ============================================================
# Cell 3 - Validate table grain
# ============================================================
grain_definitions = {
    "dim_customer": ["customer_key"],
    "dim_seller": ["seller_key"],
    "dim_product": ["product_key"],
    "dim_date": ["date_key"],
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_order_payments": ["order_id", "payment_sequential"],
    "fact_order_reviews": ["review_record_key"]}

for table_name, keys in grain_definitions.items():
    df = spark.table(table_name)
    row_count = df.count()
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
    issues = null_rows + duplicate_groups
    status = "PASS" if issues == 0 else "FAIL"
    validation_results.append((
        table_name,
        "Grain: unique, non-null keys",
        row_count,
        issues,
        status,
        f"null_keys={null_rows}, duplicate_groups={duplicate_groups}"
    ))
    print(
        table_name,
        "| grain keys:", keys,
        "| null:", null_rows,
        "| duplicate groups:", duplicate_groups,
        "|", status
    )

# ============================================================
# Cell 4 - Validate dimension foreign keys
# ============================================================
fk_relationships = [
    ("fact_orders", "customer_key", "dim_customer", "customer_key"),
    ("fact_order_items", "customer_key", "dim_customer", "customer_key"),
    ("fact_order_items", "product_key", "dim_product", "product_key"),
    ("fact_order_items", "seller_key", "dim_seller", "seller_key"),
    ("fact_order_payments", "customer_key", "dim_customer", "customer_key"),
    ("fact_order_reviews", "customer_key", "dim_customer", "customer_key")]

for fact_table, fact_key, dim_table, dim_key in fk_relationships:
    fact_df = spark.table(fact_table)
    dim_df = spark.table(dim_table)
    row_count = fact_df.count()
    null_keys = fact_df.filter(
        F.col(fact_key).isNull()
    ).count()
    unmatched = (
        fact_df
        .filter(F.col(fact_key).isNotNull())
        .join(
            dim_df.select(dim_key),
            fact_df[fact_key] == dim_df[dim_key],
            "left_anti"
        )
        .count()
    )
    issues = null_keys + unmatched
    status = "PASS" if issues == 0 else "FAIL"
    validation_results.append((
        fact_table,
        f"FK {fact_key} -> {dim_table}.{dim_key}",
        row_count,
        issues,
        status,
        f"null={null_keys}, unmatched={unmatched}"
    ))
    print(
        fact_table, "->", dim_table,
        "| null:", null_keys,
        "| unmatched:", unmatched,
        "|", status
    )

# ============================================================
# Cell 5 - Validate date relationships
# ============================================================
date_dim = spark.table("dim_date")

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
    ("fact_order_reviews", "review_answer_date_key")]

for table_name, key_column in date_relationships:
    df = spark.table(table_name)
    row_count = df.count()
    unmatched = (
        df.select(key_column)
        .distinct()
        .join(
            date_dim.select("date_key"),
            df[key_column] == date_dim["date_key"],
            "left_anti"
        )
        .count()
    )
    status = "PASS" if unmatched == 0 else "FAIL"
    validation_results.append((
        table_name,
        f"Date key {key_column} -> dim_date",
        row_count,
        unmatched,
        status,
        f"unmatched date keys={unmatched}"
    ))
    print(
        table_name, "|", key_column,
        "| unmatched date keys:", unmatched,
        "|", status
    )

# ============================================================
# Cell 6 - Save validation results
# ============================================================
validation_schema = T.StructType([
    T.StructField("table_name", T.StringType(), False),
    T.StructField("check_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("issue_count", T.LongType(), False),
    T.StructField("status", T.StringType(), False),
    T.StructField("details", T.StringType(), True)])

validation_df = spark.createDataFrame(
    validation_results,
    schema=validation_schema)

validation_df = (
    validation_df
    .withColumn(
        "validated_at",
        F.lit(validation_timestamp).cast("timestamp")
    ))

validation_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold_validation_results")

print("gold_validation_results saved (independent validation).")
display(
    validation_df.orderBy(
        F.desc("issue_count"),
        "table_name",
        "check_name"
    ))

# ============================================================
# Cell 7 - Final status
# ============================================================
failed_count = validation_df.filter(
    F.col("status") == "FAIL").count()
passed_count = validation_df.filter(
    F.col("status") == "PASS").count()
print("=" * 70)
print("PHASE 5 - GOLD VALIDATION")
print("=" * 70)
print("Expected Gold tables:", len(GOLD_TABLES))
print("Passed checks:", passed_count)
print("Failed checks:", failed_count)
if failed_count > 0:
    raise ValueError(
        "Gold validation failed. Review gold_validation_results."
    )
print("ALL GOLD VALIDATION CHECKS PASSED.")
