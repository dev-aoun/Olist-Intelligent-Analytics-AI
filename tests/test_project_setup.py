
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def test_project_directories():
    required = [
        "data/raw",
        "data/processed",
        "notebooks",
        "src",
        "tests",
        "reports",
        "docs",
    ]

    for folder in required:
        assert (ROOT / folder).is_dir(), folder

def test_project_files():
    required = [
        "README.md",
        "requirements.txt",
        ".gitignore",
    ]

    for filename in required:
        assert (ROOT / filename).is_file(), filename

def test_raw_dataset_files():
    expected = [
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

    raw_dir = ROOT / "data" / "raw"

    for filename in expected:
        assert (raw_dir / filename).is_file(), filename
