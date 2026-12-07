# Olist Silver Layer Architecture

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Layer:** Silver (cleaned, standardized, validated)
**Lakehouse:** LH_Olist_Commerce
**Workspace:** Olist-Intelligent-Analytics-AI
**Status:** DRAFT — fill in the actual results after running the notebooks. Do not claim numbers before the run.

## Purpose

The Silver layer transforms raw Bronze Delta tables into
cleaned, standardized and quality-checked Delta tables.

Bronze stays exactly as it arrived from the CSVs. Every
cleaning decision happens in Silver, so any cleaned record
can be traced back to its original Bronze row.

## Input

Nine Bronze tables from LH_Olist_Commerce:

| Bronze table | Rows (Phase 3, verified) |
|---|---:|
| bronze_customers | 99,441 |
| bronze_geolocation | 1,000,163 |
| bronze_order_items | 112,650 |
| bronze_order_payments | 103,886 |
| bronze_order_reviews | 99,224 |
| bronze_orders | 99,441 |
| bronze_products | 32,951 |
| bronze_sellers | 3,095 |
| bronze_category_translation | 71 |

All Bronze columns are text. Bronze also carries three
lineage columns (`source_file`, `ingestion_timestamp`,
`ingestion_batch_id`), which Silver drops before cleaning —
otherwise no duplicate could ever be found, because the
ingestion timestamp makes every row look different.

## Processing

Transformation notebook: `NB_Olist_Silver_Transformations`
(16 cells, full rebuild, `load_mode = "full"`).

- Text standardization — trim, empty string to null; cities
  title-cased without translation; states upper case;
  payment types upper case; order status lower case;
  category English names lower case.
- Data type conversion — timestamps parsed with
  `to_timestamp`; prices and payment values to
  `decimal(18,2)`; counts and scores to `int`; coordinates
  to `double`; ZIP prefixes kept as text, left-padded to 5.
- Timestamp parsing — all five order timestamps, review
  creation/answer timestamps, item shipping-limit date.
- Exact duplicate removal — `dropDuplicates()` on all data
  columns, after transformation, before saving. Only
  geolocation is expected to lose rows (~261,831, from
  Phase 2). Every other table should keep its Bronze count;
  any other change is a finding, not a forced match.
- Business-key duplicate detection — repeated IDs are
  flagged with `dq_` columns, never used to delete rows.
  `review_id` is not unique (Phase 2: 1,603 rows share an
  id); `customer_unique_id` repeats by design and is never
  a dedupe key; geolocation keeps many rows per ZIP prefix.
- Data-quality flags — table-specific `dq_` columns for
  missing identifiers, invalid values, negative amounts,
  out-of-range scores and chronology errors.
- Delivery metric derivation — `delivery_days`,
  `estimated_days`, `delay_days`, `late_delivery_flag`.
  The late flag is set only when both actual and estimated
  delivery dates exist. Undelivered orders stay NULL.
- Transformation metadata — every Silver row carries
  `silver_run_id`, `silver_processed_at` and
  `silver_record_hash` (MD5 of the data columns, computed
  before the metadata columns are added).

## Output

Nine Silver Delta tables:

| Silver table | Grain / key |
|---|---|
| silver_customers | one row per customer record (`customer_id`) |
| silver_geolocation | one row per location record (ZIP + coordinates) |
| silver_order_items | one row per order line (`order_id` + `order_item_id`) |
| silver_order_payments | one row per payment (`order_id` + `payment_sequential`) |
| silver_order_reviews | one row per source review record (`review_id` is NOT the key) |
| silver_orders | one row per order (`order_id`) |
| silver_products | one row per product (`product_id`) |
| silver_sellers | one row per seller (`seller_id`) |
| silver_category_translation | one row per category (`product_category_name`) |

## Audit Tables

| Table | What it holds | Write mode |
|---|---|---|
| silver_transformation_log | one row per table per run: Bronze rows, rows before/after dedup, duplicates removed, Silver rows, status | append |
| silver_data_quality_results | one row per check: issue count, severity (CRITICAL / WARNING), status (PASS / WARNING / FAIL) | overwrite per run |
| silver_validation_results | one row per table: Bronze rows, Silver rows, rows removed, status | overwrite per run |
| silver_profile_results | Session 4.1 profiling output (read-only check of Bronze) | overwrite per run |

Validation notebook: `NB_Olist_Silver_Validation`
(5 cells, read-only except its own results table).

Pipeline: `PL_Olist_Silver_Transformation` — transformation
notebook first, validation second, only on success.

## Data Preservation

Bronze tables remain unchanged.

Potential data-quality problems are flagged and measured.
Records are not silently discarded because of missing values
or repeated business identifiers. The only rows removed are
exact duplicates — the same values in every data column —
and the count removed is written in the transformation log.

## Known findings to expect (Phase 2, to confirm in Silver)

- Geolocation: ~261,831 exact duplicate rows.
- Orders: 189 impossible dates (166 carrier before purchase,
  23 delivered before carrier). Kept, flagged.
- Products: 610 products (1.85%) missing category, name,
  description and photos. Kept, flagged.
- Categories: 13 categories with no English translation.
  Kept, Portuguese name kept, English left null, flagged.
- Reviews: repeated `review_id` values. Kept, flagged.
- Orders: 2,965 orders never delivered. Normal, kept.
- One order has no payment. Kept.

## Downstream

Silver tables will be used to create the Gold star schema
in Phase 5 (`fact_orders`, `fact_order_items`,
`dim_customers`, `dim_sellers`, `dim_products`, `dim_date`).
Gold reads Silver, never the CSVs and never Bronze directly.

No post-delivery information is used as an ML feature in
Silver. That is a separate feature-engineering concern for
the late-delivery model, to avoid target leakage.

## Actual run results

Verified from the real Fabric run on 2026-12-03 (Notebook 1, ChatGPT version of the notebook):

- Silver run ID: `58b1bf40-3054-4fc7-8add-0cd595344355`
- Run date: 2026-12-03 16:44 PKT (11:44 UTC); transformation step took 1 min 36 sec
- Pipeline run ID: `63b340d2-2541-4797-8511-0b585b405221` — Succeeded, 2026-12-03 17:50–17:53 PKT (Notebook1 3m 16s, Notebook2 1m 21s)
- Transformation log: 9/9 SUCCESS, 0 FAILED
- Validation: 9/9 PASS (Notebook 2 run 2026-12-03 17:09 PKT: 0 tables failed, 0 audit tables failed, 0 critical quality failures, "ALL SILVER TABLES PASSED STRUCTURAL VALIDATION")
- Critical quality failures: 0
- Warning checks: 4 — repeated review_id records 1,603; missing product category 610; carrier date before purchase 166; delivery before carrier date 23
- Geolocation exact duplicates removed: 261,831 (1,000,163 → 738,332); all other tables unchanged in row count
