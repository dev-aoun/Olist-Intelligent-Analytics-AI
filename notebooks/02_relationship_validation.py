
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT_DIR = ROOT / "reports" / "tables"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def load_csv(filename):
    path = RAW_DIR / filename

    if not path.exists():
        raise FileNotFoundError(path)

    return pd.read_csv(path, low_memory=False)


customers = load_csv("olist_customers_dataset.csv")
orders = load_csv("olist_orders_dataset.csv")
items = load_csv("olist_order_items_dataset.csv")
payments = load_csv("olist_order_payments_dataset.csv")
reviews = load_csv("olist_order_reviews_dataset.csv")
products = load_csv("olist_products_dataset.csv")
sellers = load_csv("olist_sellers_dataset.csv")
geo = load_csv("olist_geolocation_dataset.csv")
translations = load_csv("product_category_name_translation.csv")

# --------------------------------------------------
# 1. FOREIGN KEY RELATIONSHIP VALIDATION
# --------------------------------------------------

relationship_definitions = [
    {
        "relationship": "customers -> orders",
        "parent": customers,
        "parent_key": "customer_id",
        "child": orders,
        "child_key": "customer_id",
    },
    {
        "relationship": "orders -> order_items",
        "parent": orders,
        "parent_key": "order_id",
        "child": items,
        "child_key": "order_id",
    },
    {
        "relationship": "orders -> payments",
        "parent": orders,
        "parent_key": "order_id",
        "child": payments,
        "child_key": "order_id",
    },
    {
        "relationship": "orders -> reviews",
        "parent": orders,
        "parent_key": "order_id",
        "child": reviews,
        "child_key": "order_id",
    },
    {
        "relationship": "products -> order_items",
        "parent": products,
        "parent_key": "product_id",
        "child": items,
        "child_key": "product_id",
    },
    {
        "relationship": "sellers -> order_items",
        "parent": sellers,
        "parent_key": "seller_id",
        "child": items,
        "child_key": "seller_id",
    },
    {
        "relationship": "category_translation -> products",
        "parent": translations,
        "parent_key": "product_category_name",
        "child": products,
        "child_key": "product_category_name",
    },
]

relationship_results = []

for definition in relationship_definitions:
    parent = definition["parent"]
    child = definition["child"]

    parent_key = definition["parent_key"]
    child_key = definition["child_key"]

    parent_values = set(
        parent[parent_key].dropna().unique()
    )

    child_values = child[child_key]

    eligible = child_values.notna()
    unmatched_mask = (
        eligible & ~child_values.isin(parent_values)
    )

    relationship_results.append({
        "relationship": definition["relationship"],
        "parent_distinct_keys": len(parent_values),
        "child_rows": len(child),
        "child_null_keys": int(child_values.isna().sum()),
        "unmatched_child_rows": int(unmatched_mask.sum()),
        "matched_child_rows": int(
            (eligible & ~unmatched_mask).sum()
        ),
    })

relationship_report = pd.DataFrame(relationship_results)

relationship_report.to_csv(
    OUTPUT_DIR / "phase_2_relationship_validation.csv",
    index=False
)

# --------------------------------------------------
# 2. BUSINESS RULE VALIDATION
# --------------------------------------------------

business_results = []

def record_rule(rule, total_rows, failed_rows, description):
    business_results.append({
        "rule": rule,
        "total_rows": int(total_rows),
        "failed_rows": int(failed_rows),
        "description": description,
    })


# Allowed order statuses documented in the Olist data.
allowed_statuses = {
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
}

record_rule(
    "valid_order_status",
    len(orders),
    (~orders["order_status"].isin(allowed_statuses)).sum(),
    "Order status must belong to the documented status set."
)

record_rule(
    "positive_order_item_id",
    len(items),
    (items["order_item_id"] <= 0).sum(),
    "Order item sequence must be positive."
)

record_rule(
    "positive_payment_sequence",
    len(payments),
    (payments["payment_sequential"] <= 0).sum(),
    "Payment sequence must be positive."
)

record_rule(
    "valid_payment_installments",
    len(payments),
    (payments["payment_installments"] < 0).sum(),
    "Payment installments must not be negative."
)

record_rule(
    "valid_review_score",
    len(reviews),
    (~reviews["review_score"].between(1, 5)).sum(),
    "Review scores must be between 1 and 5."
)

record_rule(
    "non_negative_product_price",
    len(items),
    (items["price"] < 0).sum(),
    "Order item prices must not be negative."
)

record_rule(
    "non_negative_freight",
    len(items),
    (items["freight_value"] < 0).sum(),
    "Freight values must not be negative."
)

business_report = pd.DataFrame(business_results)

business_report.to_csv(
    OUTPUT_DIR / "phase_2_business_rules.csv",
    index=False
)

# --------------------------------------------------
# 3. GEOGRAPHIC POSTAL PREFIX ANALYSIS
# --------------------------------------------------

geo_summary = pd.DataFrame([{
    "geolocation_rows": len(geo),
    "distinct_postal_prefixes": (
        geo["geolocation_zip_code_prefix"].nunique()
    ),
    "duplicate_postal_prefix_rows": int(
        geo.duplicated(
            subset=["geolocation_zip_code_prefix"],
            keep=False
        ).sum()
    ),
    "customer_postal_prefixes": (
        customers["customer_zip_code_prefix"].nunique()
    ),
    "seller_postal_prefixes": (
        load_csv("olist_sellers_dataset.csv")[
            "seller_zip_code_prefix"
        ].nunique()
    ),
}])

geo_summary.to_csv(
    OUTPUT_DIR / "phase_2_geolocation_summary.csv",
    index=False
)

# --------------------------------------------------
# 4. FINAL OUTPUT
# --------------------------------------------------

print("\n========== RELATIONSHIP VALIDATION ==========")
print(relationship_report.to_string(index=False))

print("\n========== BUSINESS RULE VALIDATION ==========")
print(business_report.to_string(index=False))

print("\n========== GEOLOCATION SUMMARY ==========")
print(geo_summary.to_string(index=False))

print("\nRelationship and business-rule validation completed.")
