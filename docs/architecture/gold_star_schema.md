# Olist Gold Layer - Star Schema Architecture

## Objective

Transform the nine validated Silver tables into a business-ready
dimensional model for Power BI analytics.

## Dimensions

- dim_customer
- dim_seller
- dim_product
- dim_date

## Fact Tables

- fact_orders
- fact_order_items
- fact_order_payments
- fact_order_reviews

## Fact Table Grain

### fact_orders
One record per order_id.

### fact_order_items
One record per order_id and order_item_id.

### fact_order_payments
One record per order_id and payment_sequential.

### fact_order_reviews
One distinct source review record. The fact key is
review_record_key (silver_record_hash). review_id is kept as a
descriptive identifier only, because 1,603 rows share a review_id
(Phase 4 warning) and it is not unique.

## Surrogate Keys

Deterministic 64-bit hash keys (xxhash64) are generated for customer,
seller and product dimensions. The date dimension uses an integer
YYYYMMDD key and 0 for unknown dates.

Key uniqueness is validated in the modeling notebook (Cell 5-8)
and again in the validation notebook. A duplicate key stops the
build - it is investigated, never ignored.

## Relationships

Dimensions filter fact tables through one-to-many relationships.
No direct fact-to-fact relationships are defined.

## Data Preservation

Natural identifiers are retained for traceability.
Unmatched records are not silently removed (left joins).

## Gold Audit Tables

- gold_modeling_log
- gold_validation_results

## Downstream

The Gold model is designed for a Power BI semantic model.

## Run Results

Modeling notebook run: SUCCESS, 2026-12-04 23:32 PKT (1 min 57 sec).

- Gold run ID: 0b0baf8c-a3b1-4fd2-9f5f-629d8f48c81a
- Run date: 2026-12-04 23:32 PKT
- Modeling notebook run ID: 0b0baf8c-a3b1-4fd2-9f5f-629d8f48c81a
- Validation notebook run: 2026-12-04 23:35–23:36 PKT, 7 cells, all succeeded
- Pipeline run ID: 50dd40a7-93b5-42a4-b910-a23f6ed5ff76, Succeeded,
  2026-12-04 23:45–23:50 PKT (modeling 3m 4s, validation 1m 52s)
- Row counts: dim_customer 99,441 / dim_seller 3,095 / dim_product 32,951 /
  dim_date 1,315 / fact_orders 99,441 / fact_order_items 112,650 /
  fact_order_payments 103,886 / fact_order_reviews 99,224
- Validation (modeling checks): 43 passed / 0 failed.
- Validation (independent checks): 32 passed / 0 failed — 8 table-existence,
  8 grain-uniqueness, 6 foreign-key and 10 date-relationship checks.

Note: the first modeling run the same evening (5af39d9a-9b9b-4bd5-a5fe-81a6d7279308)
failed at Cell 11 because Silver has no estimated_days / delay_days.
Gold derives both from the timestamps in Cell 11; no Silver re-run was needed.
