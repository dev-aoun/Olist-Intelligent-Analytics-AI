# Olist Gold Data Dictionary

## Dimensions

| Table | Primary Key | Description |
|---|---|---|
| dim_customer | customer_key | Customer attributes |
| dim_seller | seller_key | Seller attributes |
| dim_product | product_key | Product and category attributes |
| dim_date | date_key | Calendar attributes |

## Fact Tables

| Table | Grain | Key Measures |
|---|---|---|
| fact_orders | One row per order | Order count, item value, freight, payment |
| fact_order_items | One row per order item | Quantity, price, freight |
| fact_order_payments | One row per payment sequence | Payment value, installments |
| fact_order_reviews | One distinct review record | Review score, review count |

## Important Keys

Customer, seller and product facts retain their natural IDs
alongside the dimension surrogate keys.

Date keys use YYYYMMDD. Key 0 represents an unknown date.

Review fact key is review_record_key (silver_record_hash).
review_id is not unique and is never used as a key.

## Technical Metadata

- gold_run_id
- gold_processed_at

## Modeling Rules

- No direct fact-to-fact relationships.
- One-to-many dimension relationships.
- Separate fact tables for separate business grains.
- Review IDs are not assumed to be unique.
- Items and payments are aggregated per order BEFORE joining,
  so money is never multiplied by a join.
- Undelivered orders stay in fact_orders with null delivery
  measures; late_delivery_flag is null for them, never false.
- estimated_days and delay_days do not exist in Silver — Gold
  derives them from the timestamps in Cell 11 of the modeling
  notebook (estimated − purchase, delivered − estimated).
