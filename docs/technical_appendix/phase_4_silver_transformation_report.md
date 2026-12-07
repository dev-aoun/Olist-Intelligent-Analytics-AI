# Phase 4 - Silver Transformation Report

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Phase:** 4 — Silver Layer: Data Cleaning, Transformation & Quality Engineering
**Status:** DRAFT — sections 3–8 to be filled from the actual Fabric run. No numbers in this report are final until the notebooks have run.

## 1. Objective

Transform the nine Bronze tables into standardized,
validated Silver Delta tables in Microsoft Fabric.

Bronze stays unchanged. Silver is a full rebuild from
Bronze each run, with exact duplicates removed, problems
flagged (never silently deleted), and every step written
to audit tables.

## 2. Environment

- Workspace: Olist-Intelligent-Analytics-AI
- Lakehouse: LH_Olist_Commerce
- Profiling notebook (Session 4.1, read-only): NB_Olist_Silver_Profiling
- Transformation notebook: NB_Olist_Silver_Transformations (16 cells)
- Validation notebook: NB_Olist_Silver_Validation (5 cells)
- Pipeline: PL_Olist_Silver_Transformation (transformation first, validation second, on success only)

Note on naming: the earlier working draft used the singular
name `NB_Olist_Silver_Transformation` and a minimal cleaning
notebook (`NB_Olist_Silver_Cleaning_DRAFT.py`, do-not-run).
The full Phase 4 plan uses the plural
`NB_Olist_Silver_Transformations`. The plural name is the
one to create in Fabric. The draft is superseded and must
not be run.

Note on the pasted plan: the code pasted on 2026-12-03 was
cut off in the middle of Cells 2, 3, 4, 5, 6, 7, 8, 10, 13
and 15 of the transformation notebook, and Cells 2, 3 and 5
of the validation notebook. The files delivered with this
report are the complete, rebuilt versions. Three fixes were
made so they run: (1) Bronze lineage columns are dropped
before dedup and hashing; (2) `add_silver_metadata(df)`
computes the record hash itself; (3) the quality-check cell
and the final summary cell are complete.

## 3. Tables Created

Verified from the real Fabric run on 2026-12-03, run ID `58b1bf40-3054-4fc7-8add-0cd595344355`:

| Silver table | Rows | Columns |
|---|---:|---:|
| silver_customers | 99,441 | 13 |
| silver_geolocation | 738,332 | 13 |
| silver_order_items | 112,650 | 17 |
| silver_order_payments | 103,886 | 15 |
| silver_order_reviews | 99,224 | 17 |
| silver_orders | 99,441 | 22 |
| silver_products | 32,951 | 19 |
| silver_sellers | 3,095 | 11 |
| silver_category_translation | 71 | 10 |

Audit tables: `silver_transformation_log`, `silver_data_quality_results`, `silver_validation_results`, plus `silver_profile_results` from Session 4.1.

## 4. Transformations

[Describe the actual transformations, confirmed by the run.]

- Data type conversions: timestamps, decimals, integers, doubles — as per the data dictionary.
- Standardization: city title case, states upper case, payment types upper case, order status lower case, English categories lower case, ZIP left-padded to 5 digits as text.
- Duplicate handling: exact duplicates removed per table (counts in section 6). Repeated `review_id` values flagged, not deleted. `customer_unique_id` never used as a dedupe key. Geolocation keeps many rows per ZIP prefix.
- Delivery metrics: `delivery_days`, `estimated_days`, `delay_days`, `late_delivery_flag` (null when a date is missing).

## 5. Data Quality

Actual results from `silver_data_quality_results` (26 checks, run ID `58b1bf40-3054-4fc7-8add-0cd595344355`):

- Critical failed checks: **0**
- Warning checks: **4**
  1. `silver_order_reviews` — Repeated review_id records: **1,603** (WARNING). Rows kept and flagged, as planned.
  2. `silver_products` — Missing product category: **610** (WARNING).
  3. `silver_orders` — Carrier date before purchase: **166** (WARNING).
  4. `silver_orders` — Delivery before carrier date: **23** (WARNING).
- All other 22 checks PASS with 0 issues: no missing key IDs, no negative prices, freight or payments, no invalid review scores, no invalid coordinates.
- The 166 + 23 impossible dates total 189, exactly as Phase 2 found.

A warning is not a failure. Warnings stay visible until their business meaning is understood.

## 6. Row Counts

[Insert the actual Bronze and Silver row counts from `silver_transformation_log` and `silver_validation_results`.]

Expected from Phase 2 (confirmed, not forced): only geolocation loses rows (261,831 exact duplicates, 1,000,163 → 738,332). Every other table matches Bronze.

| Silver table | Bronze rows | Silver rows | Removed |
|---|---:|---:|---:|
| silver_customers | 99,441 | 99,441 | 0 |
| silver_geolocation | 1,000,163 | 738,332 | 261,831 |
| silver_order_items | 112,650 | 112,650 | 0 |
| silver_order_payments | 103,886 | 103,886 | 0 |
| silver_order_reviews | 99,224 | 99,224 | 0 |
| silver_orders | 99,441 | 99,441 | 0 |
| silver_products | 32,951 | 32,951 | 0 |
| silver_sellers | 3,095 | 3,095 | 0 |
| silver_category_translation | 71 | 71 | 0 |

## 7. Pipeline Execution

- Pipeline run ID: `63b340d2-2541-4797-8511-0b585b405221`
- Execution status: Succeeded
- Execution date: 2026-12-03, 17:50–17:53 PKT
- Silver run ID: pipeline run generated a new ID starting `ecda2140-15f6-415c-…` (visible prefix from the quality-results and log screenshots; full ID to confirm from `silver_transformation_log`). The log now holds 18 rows — 9 from the standalone run (58b1bf40…) and 9 from the pipeline run (ecda2140…) — with identical counts in both runs, including geolocation 261,831 duplicates removed each time.
- Notebook runs: transformation Succeeded 3m 16s (Notebook1, 17:50 PKT), validation Succeeded 1m 21s (Notebook2, 17:53 PKT); standalone runs before that: transformation SUCCESS (2026-12-03 16:44 PKT, run ID 58b1bf40-3054-4fc7-8add-0cd595344355), validation SUCCESS (2026-12-03 17:09 PKT, 9/9 PASS, 0 failed tables, 0 failed audit tables, 0 critical quality failures)

## 8. Issues and Limitations

Confirmed by the real run on 2026-12-03 (run ID `58b1bf40-3054-4fc7-8add-0cd595344355`):

- Geolocation exact duplicates: 261,831 removed, as expected.
- Orders with impossible dates: 189 (166 carrier before purchase + 23 delivered before carrier). Kept, flagged.
- Incomplete products: 610 with missing category. Kept, flagged.
- Categories with no English translation: 13 — to confirm from the Silver tables (the quality table only flagged missing category names, 0).
- Repeated `review_id` values: 1,603 rows share an id. Kept, flagged.
- 2,965 undelivered orders and 1 order with no payment — normal, kept (no quality check failed on these).
- Minor note: the run showed data-skew warnings on two Spark stages for geolocation. That is normal for this table and did not fail anything; all 20 Spark jobs succeeded.

## 9. Evidence

Evidence folder: `reports/evidence/phase_4/`

| Screenshot | What it must show |
|---|---|
| `01_silver_tables.png` | All nine Silver tables in Fabric |
| `02_customer_transformation.png` | Customer Silver table and standardized columns |
| `03_orders_transformation.png` | Order timestamps and delivery calculations |
| `04_quality_results.png` | Data-quality results table |
| `05_transformation_log.png` | Transformation log and row counts |
| `06_validation_results.png` | Nine Silver validation results |
| `07_pipeline_success.png` | Successful pipeline run |
| `08_silver_summary.png` | Final notebook summary |

Create the folders first (PowerShell, from the project directory):

```powershell
cd E:\Olist-Intelligent-Analytics-AI
New-Item -ItemType Directory -Force `
    .\reports\evidence\phase_4, `
    .\reports\tables\phase_4, `
    .\docs\architecture, `
    .\docs\data_dictionary, `
    .\docs\technical_appendix | Out-Null
Write-Host "Phase 4 folders created."
```

## 10. Conclusion

Phase 4 is complete. All nine Silver tables were created from Bronze with a full rebuild, twice — once standalone and once through the pipeline — with identical results both times. Transformation: 9/9 SUCCESS. Validation: 9/9 PASS. Critical quality failures: 0. The four warnings are real, documented findings, not errors: 1,603 repeated review IDs (kept and flagged), 610 products with no category, and 189 orders with impossible dates (166 carrier before purchase, 23 delivered before carrier). Only exact duplicates were removed — 261,831 geolocation rows — and every other table kept its Bronze row count. Bronze tables were not changed. All eight evidence screenshots were captured and verified on 2026-12-03. The Silver layer is ready for Phase 5 Gold (star schema).
