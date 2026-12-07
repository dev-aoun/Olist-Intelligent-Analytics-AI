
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

file_results = []
column_results = []

for filename in EXPECTED_FILES:
    path = RAW_DIR / filename

    if not path.exists():
        file_results.append({
            "file": filename,
            "exists": False,
            "rows": None,
            "columns": None,
            "size_mb": None,
            "status": "MISSING",
        })
        continue

    df = pd.read_csv(path, low_memory=False)

    file_results.append({
        "file": filename,
        "exists": True,
        "rows": len(df),
        "columns": len(df.columns),
        "size_mb": round(path.stat().st_size / (1024 ** 2), 3),
        "status": "PASS",
    })

    for column in df.columns:
        column_results.append({
            "file": filename,
            "column": column,
            "dtype": str(df[column].dtype),
            "missing_count": int(df[column].isna().sum()),
            "missing_percent": round(
                df[column].isna().mean() * 100, 2
            ),
            "distinct_count": int(df[column].nunique()),
        })

files_report = pd.DataFrame(file_results)
columns_report = pd.DataFrame(column_results)

files_report.to_csv(
    OUTPUT_DIR / "dataset_inventory.csv", index=False
)

columns_report.to_csv(
    OUTPUT_DIR / "dataset_column_profile.csv", index=False
)

print("\n========== DATASET INVENTORY ==========")
print(files_report.to_string(index=False))

print("\n========== COLUMN PROFILE ==========")
print(columns_report.head(30).to_string(index=False))

if not files_report["exists"].all():
    raise FileNotFoundError(
        "Some expected dataset files are missing."
    )

print("\nAll nine expected CSV files were found and audited.")
