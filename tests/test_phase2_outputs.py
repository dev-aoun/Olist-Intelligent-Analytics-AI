"""Phase 2 tests - check that all Phase 2 outputs exist and match the
verified findings from the real runs.
Run: python -m pytest tests\\test_phase2_outputs.py -v
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TABLES = ROOT / "reports" / "tables"
FIGURES = ROOT / "reports" / "figures"

EXPECTED_ROWS = {
    "olist_customers_dataset.csv": 99441,
    "olist_geolocation_dataset.csv": 1000163,
    "olist_order_items_dataset.csv": 112650,
    "olist_order_payments_dataset.csv": 103886,
    "olist_order_reviews_dataset.csv": 99224,
    "olist_orders_dataset.csv": 99441,
    "olist_products_dataset.csv": 32951,
    "olist_sellers_dataset.csv": 3095,
    "product_category_name_translation.csv": 71,
}

PHASE2_TABLES = [
    "phase_2_dataset_inventory.csv",
    "phase_2_data_dictionary.csv",
    "phase_2_missing_values.csv",
    "phase_2_exact_duplicates.csv",
    "phase_2_key_quality.csv",
    "phase_2_numeric_quality.csv",
    "phase_2_date_quality.csv",
    "phase_2_timestamp_rules.csv",
    "phase_2_relationship_validation.csv",
    "phase_2_business_rules.csv",
    "phase_2_geolocation_summary.csv",
]

EDA_TABLES = [
    "eda_order_status.csv",
    "eda_monthly_orders.csv",
    "eda_payment_methods.csv",
    "eda_review_scores.csv",
    "eda_product_categories.csv",
    "eda_delivery_performance.csv",
    "eda_customer_states.csv",
    "eda_seller_states.csv",
    "eda_business_kpis.csv",
]

EDA_FIGURES = [
    "order_status_distribution.png",
    "monthly_order_trend.png",
    "payment_methods.png",
    "review_score_distribution.png",
    "top_product_categories.png",
    "delivery_time_distribution.png",
]

EXPECTED_TABLE_NAMES = {
    "olist_customers_dataset",
    "olist_geolocation_dataset",
    "olist_order_items_dataset",
    "olist_order_payments_dataset",
    "olist_order_reviews_dataset",
    "olist_orders_dataset",
    "olist_products_dataset",
    "olist_sellers_dataset",
    "product_category_name_translation",
}


def test_phase2_tables_exist():
    missing = [f for f in PHASE2_TABLES if not (TABLES / f).is_file()]
    assert not missing, f"missing tables: {missing}"


def test_eda_tables_exist():
    missing = [f for f in EDA_TABLES if not (TABLES / f).is_file()]
    assert not missing, f"missing EDA tables: {missing}"


def test_eda_figures_exist():
    missing = [f for f in EDA_FIGURES if not (FIGURES / f).is_file()]
    assert not missing, f"missing figures: {missing}"


def test_inventory_all_pass():
    inv = pd.read_csv(TABLES / "phase_2_dataset_inventory.csv")
    assert len(inv) == 9
    assert (inv["status"] == "PASS").all()
    for filename, rows in EXPECTED_ROWS.items():
        got = int(inv.loc[inv["filename"] == filename, "rows"].iloc[0])
        assert got == rows, f"{filename}: {got} != {rows}"


def test_data_dictionary_covers_all_tables():
    dd = pd.read_csv(TABLES / "phase_2_data_dictionary.csv")
    assert set(dd["table_name"].unique()) == EXPECTED_TABLE_NAMES
    assert len(dd) >= 52  # 52 columns across the 9 files


def test_missing_values_known_findings():
    mv = pd.read_csv(TABLES / "phase_2_missing_values.csv")

    def missing(table, column):
        row = mv[(mv["table"] == table) & (mv["column"] == column)]
        return int(row["missing_count"].iloc[0])

    assert missing("reviews", "review_comment_title") == 87656
    assert missing("reviews", "review_comment_message") == 58247
    assert missing("orders", "order_delivered_customer_date") == 2965


def test_no_exact_duplicates_except_geolocation():
    dup = pd.read_csv(TABLES / "phase_2_exact_duplicates.csv")
    geo = dup.loc[dup["table"] == "geolocation", "exact_duplicate_rows"].iloc[0]
    assert int(geo) == 261831
    others = dup[dup["table"] != "geolocation"]
    assert (others["exact_duplicate_rows"] == 0).all()


def test_key_quality():
    keys = pd.read_csv(TABLES / "phase_2_key_quality.csv")
    reviews = keys.loc[keys["table"] == "reviews", "duplicate_key_rows"].iloc[0]
    assert int(reviews) == 1603  # review_id is not unique
    others = keys[keys["table"] != "reviews"]
    assert (others["duplicate_key_rows"] == 0).all()
    assert (keys["missing_key_rows"] == 0).all()


def test_numeric_quality_all_clean():
    num = pd.read_csv(TABLES / "phase_2_numeric_quality.csv")
    assert (num["failed_rows"] == 0).all()


def test_date_quality_all_parse():
    dates = pd.read_csv(TABLES / "phase_2_date_quality.csv")
    assert (dates["invalid_after_parsing"] == 0).all()


def test_timestamp_rules_known_violations():
    rules = pd.read_csv(TABLES / "phase_2_timestamp_rules.csv")

    def failed(rule):
        return int(rules.loc[rules["rule"] == rule, "failed_rows"].iloc[0])

    assert failed("carrier_before_purchase") == 166
    assert failed("customer_delivery_before_carrier") == 23
    assert failed("approval_before_purchase") == 0
    assert failed("customer_delivery_before_purchase") == 0


def test_relationship_validation():
    rel = pd.read_csv(TABLES / "phase_2_relationship_validation.csv")
    cat = rel[rel["relationship"] == "category_translation -> products"]
    assert int(cat["unmatched_child_rows"].iloc[0]) == 13
    assert int(cat["child_null_keys"].iloc[0]) == 610
    others = rel[rel["relationship"] != "category_translation -> products"]
    assert (others["unmatched_child_rows"] == 0).all()


def test_business_rules_all_pass():
    rules = pd.read_csv(TABLES / "phase_2_business_rules.csv")
    assert (rules["failed_rows"] == 0).all()


def test_geolocation_summary():
    geo = pd.read_csv(TABLES / "phase_2_geolocation_summary.csv").iloc[0]
    assert int(geo["geolocation_rows"]) == 1000163
    assert int(geo["distinct_postal_prefixes"]) == 19015
    assert int(geo["duplicate_postal_prefix_rows"]) == 999120


def test_delivery_performance():
    perf = pd.read_csv(TABLES / "eda_delivery_performance.csv").iloc[0]
    assert int(perf["late_order_count"]) == 7827
    assert abs(float(perf["late_order_percent"]) - 8.11) < 0.05
    assert float(perf["average_delivery_days"]) > 0


def test_business_kpis():
    kpis = pd.read_csv(TABLES / "eda_business_kpis.csv")
    if "metric" in kpis.columns:
        values = dict(zip(kpis["metric"], kpis["value"]))
        assert int(float(values["Total orders"])) == 99441
        assert 1 <= float(values["Average review score"]) <= 5
    else:
        row = kpis.iloc[0]
        assert int(row["total_orders"]) == 99441
        assert 1 <= float(row["avg_review_score"]) <= 5
