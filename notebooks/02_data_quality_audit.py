
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT_DIR = ROOT / "reports" / "tables"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

data = {
    name: pd.read_csv(RAW_DIR / filename, low_memory=False)
    for name, filename in FILES.items()
}

# --------------------------------------------------
# 1. MISSING VALUES
# --------------------------------------------------

missing_records = []

for table_name, df in data.items():
    for column in df.columns:
        missing_records.append({
            "table": table_name,
            "column": column,
            "missing_count": int(df[column].isna().sum()),
            "missing_percent": round(
                df[column].isna().mean() * 100, 2
            ),
        })

missing_report = pd.DataFrame(missing_records)

missing_report.to_csv(
    OUTPUT_DIR / "phase_2_missing_values.csv",
    index=False
)

# --------------------------------------------------
# 2. EXACT DUPLICATE ROWS
# --------------------------------------------------

duplicate_records = []

for table_name, df in data.items():
    duplicate_records.append({
        "table": table_name,
        "total_rows": len(df),
        "exact_duplicate_rows": int(
            df.duplicated().sum()
        ),
    })

duplicate_report = pd.DataFrame(duplicate_records)

duplicate_report.to_csv(
    OUTPUT_DIR / "phase_2_exact_duplicates.csv",
    index=False
)

# --------------------------------------------------
# 3. DUPLICATE KEY CANDIDATES
# --------------------------------------------------

key_definitions = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"],
    "reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "category_translation": ["product_category_name"],
}

key_records = []

for table_name, columns in key_definitions.items():
    df = data[table_name]

    missing_key_rows = int(df[columns].isna().any(axis=1).sum())
    duplicate_key_rows = int(
        df.duplicated(subset=columns, keep=False).sum()
    )

    key_records.append({
        "table": table_name,
        "candidate_key": " + ".join(columns),
        "missing_key_rows": missing_key_rows,
        "duplicate_key_rows": duplicate_key_rows,
        "total_rows": len(df),
    })

key_report = pd.DataFrame(key_records)

key_report.to_csv(
    OUTPUT_DIR / "phase_2_key_quality.csv",
    index=False
)

# --------------------------------------------------
# 4. NUMERIC BUSINESS RULES
# --------------------------------------------------

numeric_checks = []

def add_numeric_check(table, column, condition_name, count):
    numeric_checks.append({
        "table": table,
        "column": column,
        "rule": condition_name,
        "failed_rows": int(count),
    })

items = data["items"]
payments = data["payments"]
reviews = data["reviews"]

add_numeric_check(
    "items",
    "price",
    "Negative price",
    (items["price"] < 0).sum()
)

add_numeric_check(
    "items",
    "freight_value",
    "Negative freight value",
    (items["freight_value"] < 0).sum()
)

add_numeric_check(
    "payments",
    "payment_value",
    "Negative payment value",
    (payments["payment_value"] < 0).sum()
)

add_numeric_check(
    "reviews",
    "review_score",
    "Review score outside 1-5",
    (~reviews["review_score"].between(1, 5)).sum()
)

numeric_report = pd.DataFrame(numeric_checks)

numeric_report.to_csv(
    OUTPUT_DIR / "phase_2_numeric_quality.csv",
    index=False
)

# --------------------------------------------------
# 5. DATE QUALITY
# --------------------------------------------------

orders = data["orders"].copy()

date_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

for column in date_columns:
    orders[column] = pd.to_datetime(
        orders[column],
        errors="coerce"
    )

date_records = []

for column in date_columns:
    original_non_null = data["orders"][column].notna().sum()

    date_records.append({
        "column": column,
        "original_non_null": int(original_non_null),
        "invalid_after_parsing": int(
            data["orders"][column].notna().sum()
            - orders[column].notna().sum()
        ),
        "missing_after_parsing": int(
            orders[column].isna().sum()
        ),
    })

date_report = pd.DataFrame(date_records)

date_report.to_csv(
    OUTPUT_DIR / "phase_2_date_quality.csv",
    index=False
)

# Check timestamp sequence only when both timestamps exist.
timestamp_rules = [
    (
        "approval_before_purchase",
        "order_approved_at",
        "order_purchase_timestamp",
    ),
    (
        "carrier_before_purchase",
        "order_delivered_carrier_date",
        "order_purchase_timestamp",
    ),
    (
        "customer_delivery_before_purchase",
        "order_delivered_customer_date",
        "order_purchase_timestamp",
    ),
    (
        "customer_delivery_before_carrier",
        "order_delivered_customer_date",
        "order_delivered_carrier_date",
    ),
]

timestamp_records = []

for rule_name, later_col, earlier_col in timestamp_rules:
    valid = orders[later_col].notna() & orders[earlier_col].notna()

    failed = (
        valid & (orders[later_col] < orders[earlier_col])
    ).sum()

    timestamp_records.append({
        "rule": rule_name,
        "comparable_rows": int(valid.sum()),
        "failed_rows": int(failed),
    })

timestamp_report = pd.DataFrame(timestamp_records)

timestamp_report.to_csv(
    OUTPUT_DIR / "phase_2_timestamp_rules.csv",
    index=False
)

# --------------------------------------------------
# 6. CONSOLIDATED QUALITY SUMMARY
# --------------------------------------------------

print("\n========== MISSING VALUES ==========")
print(
    missing_report.sort_values(
        "missing_count", ascending=False
    ).head(20).to_string(index=False)
)

print("\n========== EXACT DUPLICATES ==========")
print(duplicate_report.to_string(index=False))

print("\n========== KEY QUALITY ==========")
print(key_report.to_string(index=False))

print("\n========== NUMERIC QUALITY ==========")
print(numeric_report.to_string(index=False))

print("\n========== DATE QUALITY ==========")
print(date_report.to_string(index=False))

print("\n========== TIMESTAMP RULES ==========")
print(timestamp_report.to_string(index=False))

print("\nQuality audit reports generated successfully.")
