
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUTPUT_DIR = ROOT / "reports" / "tables"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

EXPECTED_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]

results = []

for filename in EXPECTED_FILES:
    path = RAW_DIR / filename

    record = {
        "filename": filename,
        "exists": path.exists(),
        "size_mb": None,
        "rows": None,
        "columns": None,
        "status": "MISSING",
        "error": None,
    }

    if path.exists():
        record["size_mb"] = round(
            path.stat().st_size / (1024 ** 2), 3
        )

        try:
            df = pd.read_csv(path, low_memory=False)

            record["rows"] = len(df)
            record["columns"] = len(df.columns)
            record["status"] = "PASS"

        except Exception as exc:
            record["status"] = "READ_ERROR"
            record["error"] = str(exc)

    results.append(record)

inventory = pd.DataFrame(results)

inventory.to_csv(
    OUTPUT_DIR / "phase_2_dataset_inventory.csv",
    index=False
)

print("\n========== DATASET INVENTORY ==========")
print(inventory.to_string(index=False))

if not (inventory["status"] == "PASS").all():
    raise RuntimeError(
        "Dataset inventory failed. Check missing or unreadable files."
    )

print("\nSUCCESS: All nine CSV files were read successfully.")
