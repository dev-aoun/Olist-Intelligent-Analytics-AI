# Phase 5 - Gold Dimensional Modeling Report

## 1. Objective

Build a validated Gold dimensional model from the Silver layer.

## 2. Environment

Workspace: Olist-Intelligent-Analytics-AI
Lakehouse: LH_Olist_Commerce

Modeling notebook: NB_Olist_Gold_Modeling
Validation notebook: NB_Olist_Gold_Validation
Pipeline: PL_Olist_Gold_Modeling

Modeling run ID: 0b0baf8c-a3b1-4fd2-9f5f-629d8f48c81a
Modeling run date: 2026-12-04 23:32 PKT (18:32 UTC), run time 1 min 57 sec

## 3. Dimensions

| Gold table | Rows | Columns | Key |
| --- | --- | --- | --- |
| dim_customer | 99,441 | 8 | customer_key |
| dim_seller | 3,095 | 7 | seller_key |
| dim_product | 32,951 | 14 | product_key |
| dim_date | 1,315 | 12 | date_key |

dim_date covers 2016-09-04 to 2020-04-09, built as a continuous calendar from all 8 Silver date columns, plus the unknown-date row with date_key 0.

## 4. Fact Tables

| Gold table | Grain | Rows | Columns |
| --- | --- | --- | --- |
| fact_orders | One row per order_id | 99,441 | 25 |
| fact_order_items | One row per (order_id, order_item_id) | 112,650 | 16 |
| fact_order_payments | One row per (order_id, payment_sequential) | 103,886 | 11 |
| fact_order_reviews | One distinct source review record | 99,224 | 14 |

## 5. Surrogate Keys

Deterministic 64-bit hash keys (xxhash64) for customer, seller and product dimensions; integer YYYYMMDD keys for the date dimension, with key 0 for unknown dates. Uniqueness was checked in the modeling notebook (Cells 5–8) and every key was unique: dim_customer 99,441, dim_seller 3,095, dim_product 32,951, dim_date 1,315.

## 6. Fact Grain

Grain checks passed for all 8 tables: no null keys and no duplicate keys. fact_orders is unique on order_id (99,441 rows); fact_order_items on (order_id, order_item_id) (112,650 rows); fact_order_payments on (order_id, payment_sequential) (103,886 rows); fact_order_reviews on review_record_key = silver_record_hash (99,224 rows). review_id is NOT the fact key, because 1,603 rows share a review_id.

## 7. Relationships

All 6 foreign-key checks passed with 0 null and 0 unmatched keys: fact_orders, fact_order_items, fact_order_payments and fact_order_reviews to dim_customer; fact_order_items to dim_product and dim_seller. Order references: 0 unmatched item, payment or review orders against fact_orders. All 10 date-key checks passed with 0 unmatched keys against dim_date (purchase, approval, carrier, delivery and estimated-delivery keys on fact_orders; purchase and shipping-limit keys on fact_order_items; purchase key on fact_order_payments; review creation and answer keys on fact_order_reviews).

## 8. Data Quality

43 checks recorded in gold_validation_results (modeling checks): **43 PASS, 0 FAIL**. The first modeling run the same evening (run 5af39d9a-9b9b-4bd5-a5fe-81a6d7279308, 23:29 PKT) failed at Cell 11 because the real Silver table has no estimated_days or delay_days columns — only delivery_days and late_delivery_flag. The fix: Gold derives estimated_days (estimated − purchase) and delay_days (delivered − estimated) from the timestamps in Cell 11. No Silver re-run was needed. The rerun at 23:32 PKT passed all 43 checks.

Independent validation notebook ran 2026-12-04 23:35–23:36 PKT (7 cells, all succeeded) and overwrote gold_validation_results with its own results, as designed: **32 checks, 32 PASS, 0 FAIL** — 8 table-existence checks (row counts match the modeling run exactly), 8 grain-uniqueness checks (0 null keys, 0 duplicate groups on all 8 tables), 6 foreign-key checks and 10 date-relationship checks.

## 9. Pipeline Execution

Pipeline run ID: 50dd40a7-93b5-42a4-b910-a23f6ed5ff76
Execution status: Succeeded
Execution date: 2026-12-04 23:45–23:50 PKT
Activity 1 (NB_Olist_Gold_Modeling): Succeeded, started 23:45:25 PKT, duration 3m 4s.
Activity 2 (NB_Olist_Gold_Validation): Succeeded, started 23:48:31 PKT, duration 1m 52s.
No schedule set — one-time historical build, as designed.

Modeling notebook run (standalone): 0b0baf8c-a3b1-4fd2-9f5f-629d8f48c81a, SUCCESS, 2026-12-04 23:32 PKT.

## 10. Limitations

- Full rebuilds only; no SCD Type 2 and no incremental Gold in this phase (later enhancement only).
- Silver has no estimated_days / delay_days — Gold derives both from timestamps (see Section 8). Silver's delivery_days and late_delivery_flag are used as stored.
- 775 orders have no order items (98,666 orders with items) and 1 order has no payment (99,440 orders with payments). Both are kept in fact_orders through left joins, never deleted.
- 2,965 undelivered orders stay in fact_orders with null delivery measures; late_delivery_flag stays null when a date is missing.
- 610 products have no category ("unknown" in dim_product); 13 categories have no English translation (English stays null, never guessed).
- 189 orders have impossible dates (carrier before purchase, delivered before carrier). They are kept, not corrected or deleted.
- 1,603 repeated review_ids are handled by using review_record_key (silver_record_hash) as the fact key.

## 11. Conclusion

The Gold star schema is built and fully verified: 4 dimensions and 4 fact tables from the 9 Silver tables, deterministic surrogate keys, no null or duplicate keys, no unmatched foreign keys and no unmatched date keys. Modeling checks passed 43/43 and independent validation passed 32/32, both on 2026-12-04. The model is ready for the Power BI semantic model (Phase 6). Pipeline run still to be recorded in Section 9.
