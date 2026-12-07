
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"

FIG_DIR = ROOT / "reports" / "figures"
TABLE_DIR = ROOT / "reports" / "tables"

FIG_DIR.mkdir(parents=True, exist_ok=True)
TABLE_DIR.mkdir(parents=True, exist_ok=True)


def load_csv(filename):
    path = RAW_DIR / filename

    if not path.exists():
        raise FileNotFoundError(path)

    return pd.read_csv(path, low_memory=False)


orders = load_csv("olist_orders_dataset.csv")
items = load_csv("olist_order_items_dataset.csv")
payments = load_csv("olist_order_payments_dataset.csv")
reviews = load_csv("olist_order_reviews_dataset.csv")
products = load_csv("olist_products_dataset.csv")
customers = load_csv("olist_customers_dataset.csv")
sellers = load_csv("olist_sellers_dataset.csv")

# --------------------------------------------------
# 1. ORDER STATUS
# --------------------------------------------------

status_summary = (
    orders["order_status"]
    .value_counts(dropna=False)
    .rename_axis("order_status")
    .reset_index(name="order_count")
)

status_summary.to_csv(
    TABLE_DIR / "eda_order_status.csv",
    index=False
)

plt.figure(figsize=(9, 5))
plt.bar(
    status_summary["order_status"].astype(str),
    status_summary["order_count"]
)
plt.title("Order Status Distribution")
plt.xlabel("Order Status")
plt.ylabel("Number of Orders")
plt.xticks(rotation=30)
plt.tight_layout()
plt.savefig(FIG_DIR / "order_status_distribution.png", dpi=150)
plt.close()

# --------------------------------------------------
# 2. MONTHLY ORDER TREND
# --------------------------------------------------

orders["order_purchase_timestamp"] = pd.to_datetime(
    orders["order_purchase_timestamp"],
    errors="coerce"
)

monthly_orders = (
    orders.dropna(subset=["order_purchase_timestamp"])
    .assign(
        month=lambda x: x[
            "order_purchase_timestamp"
        ].dt.to_period("M").astype(str)
    )
    .groupby("month")
    .size()
    .reset_index(name="order_count")
)

monthly_orders.to_csv(
    TABLE_DIR / "eda_monthly_orders.csv",
    index=False
)

plt.figure(figsize=(12, 5))
plt.plot(
    monthly_orders["month"],
    monthly_orders["order_count"],
    marker="o"
)
plt.title("Monthly Order Volume")
plt.xlabel("Month")
plt.ylabel("Number of Orders")
plt.xticks(rotation=60)
plt.tight_layout()
plt.savefig(FIG_DIR / "monthly_order_trend.png", dpi=150)
plt.close()

# --------------------------------------------------
# 3. PAYMENT METHODS
# --------------------------------------------------

payment_summary = (
    payments.groupby("payment_type")
    .agg(
        payment_count=("payment_type", "size"),
        total_payment_value=("payment_value", "sum"),
        average_payment_value=("payment_value", "mean"),
    )
    .reset_index()
    .sort_values("total_payment_value", ascending=False)
)

payment_summary.to_csv(
    TABLE_DIR / "eda_payment_methods.csv",
    index=False
)

plt.figure(figsize=(9, 5))
plt.bar(
    payment_summary["payment_type"].astype(str),
    payment_summary["payment_count"]
)
plt.title("Payment Method Usage")
plt.xlabel("Payment Type")
plt.ylabel("Number of Payment Records")
plt.xticks(rotation=30)
plt.tight_layout()
plt.savefig(FIG_DIR / "payment_methods.png", dpi=150)
plt.close()

# --------------------------------------------------
# 4. REVIEW SCORES
# --------------------------------------------------

review_summary = (
    reviews["review_score"]
    .value_counts(dropna=False)
    .sort_index()
    .rename_axis("review_score")
    .reset_index(name="review_count")
)

review_summary.to_csv(
    TABLE_DIR / "eda_review_scores.csv",
    index=False
)

plt.figure(figsize=(8, 5))
plt.bar(
    review_summary["review_score"].astype(str),
    review_summary["review_count"]
)
plt.title("Customer Review Score Distribution")
plt.xlabel("Review Score")
plt.ylabel("Number of Reviews")
plt.tight_layout()
plt.savefig(FIG_DIR / "review_score_distribution.png", dpi=150)
plt.close()

# --------------------------------------------------
# 5. PRODUCT CATEGORIES
# --------------------------------------------------

category_summary = (
    items.merge(
        products[["product_id", "product_category_name"]],
        on="product_id",
        how="left",
        validate="many_to_one"
    )
    .groupby("product_category_name", dropna=False)
    .agg(
        item_count=("order_item_id", "count"),
        total_sales=("price", "sum"),
    )
    .reset_index()
    .sort_values("item_count", ascending=False)
)

category_summary.to_csv(
    TABLE_DIR / "eda_product_categories.csv",
    index=False
)

top_categories = category_summary.head(15).sort_values(
    "item_count"
)

plt.figure(figsize=(10, 7))
plt.barh(
    top_categories["product_category_name"].fillna("Unknown").astype(str),
    top_categories["item_count"]
)
plt.title("Top 15 Product Categories by Items Sold")
plt.xlabel("Number of Items")
plt.tight_layout()
plt.savefig(FIG_DIR / "top_product_categories.png", dpi=150)
plt.close()

# --------------------------------------------------
# 6. DELIVERY PERFORMANCE
# --------------------------------------------------

date_columns = [
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

for column in date_columns:
    orders[column] = pd.to_datetime(
        orders[column],
        errors="coerce"
    )

delivered = orders.dropna(
    subset=[
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
).copy()

delivered["actual_delivery_days"] = (
    delivered["order_delivered_customer_date"]
    - delivered["order_purchase_timestamp"]
).dt.total_seconds() / 86400

delivered["delivery_delay_days"] = (
    delivered["order_delivered_customer_date"]
    - delivered["order_estimated_delivery_date"]
).dt.total_seconds() / 86400

delivered["is_late"] = (
    delivered["delivery_delay_days"] > 0
)

delivery_summary = pd.DataFrame([{
    "delivered_orders_analyzed": len(delivered),
    "average_delivery_days": delivered[
        "actual_delivery_days"
    ].mean(),
    "median_delivery_days": delivered[
        "actual_delivery_days"
    ].median(),
    "average_delay_days": delivered[
        "delivery_delay_days"
    ].mean(),
    "late_order_count": int(delivered["is_late"].sum()),
    "late_order_percent": (
        delivered["is_late"].mean() * 100
    ),
}])

delivery_summary.to_csv(
    TABLE_DIR / "eda_delivery_performance.csv",
    index=False
)

plt.figure(figsize=(9, 5))
plt.hist(
    delivered["actual_delivery_days"],
    bins=40
)
plt.title("Actual Delivery Time Distribution")
plt.xlabel("Delivery Days")
plt.ylabel("Number of Orders")
plt.tight_layout()
plt.savefig(FIG_DIR / "delivery_time_distribution.png", dpi=150)
plt.close()

# --------------------------------------------------
# 7. GEOGRAPHIC DISTRIBUTION
# --------------------------------------------------

customer_states = (
    customers["customer_state"]
    .value_counts()
    .head(15)
    .rename_axis("state")
    .reset_index(name="customer_count")
)

seller_states = (
    sellers["seller_state"]
    .value_counts()
    .head(15)
    .rename_axis("state")
    .reset_index(name="seller_count")
)

customer_states.to_csv(
    TABLE_DIR / "eda_customer_states.csv",
    index=False
)

seller_states.to_csv(
    TABLE_DIR / "eda_seller_states.csv",
    index=False
)

# --------------------------------------------------
# 8. BASIC BUSINESS KPI SUMMARY
# --------------------------------------------------

kpis = pd.DataFrame([
    {
        "metric": "Total orders",
        "value": len(orders),
    },
    {
        "metric": "Total order items",
        "value": len(items),
    },
    {
        "metric": "Total customers",
        "value": customers["customer_unique_id"].nunique(),
    },
    {
        "metric": "Total sellers",
        "value": sellers["seller_id"].nunique(),
    },
    {
        "metric": "Total payment value",
        "value": payments["payment_value"].sum(),
    },
    {
        "metric": "Average review score",
        "value": reviews["review_score"].mean(),
    },
])

kpis.to_csv(
    TABLE_DIR / "eda_business_kpis.csv",
    index=False
)

print("\n========== EDA COMPLETED ==========")
print(kpis.to_string(index=False))
print("\nDelivery performance:")
print(delivery_summary.to_string(index=False))
print("\nCharts saved in:", FIG_DIR)
print("Tables saved in:", TABLE_DIR)
