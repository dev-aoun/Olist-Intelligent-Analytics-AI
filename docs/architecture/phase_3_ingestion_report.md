# Phase 3 Ingestion Report — Olist Bronze

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Phase:** 3 — Fabric ingestion + Bronze layer
**Dates:** 2026-12-02 to 2026-12-03
**Status:** Complete (validation 9/9 PASS, QA passed, monitoring clean)

## What was built

- Fabric workspace `Olist-Intelligent-Analytics-AI` (Fabric Trial) and Lakehouse `LH_Olist_Commerce`.
- All 9 source CSVs uploaded to `Files/bronze_source`.
- Ingestion notebook `NB_Olist_Bronze_Ingestion` (metadata-driven, Delta, full + MERGE upsert).
- Data pipeline `PL_Olist_Bronze_Ingestion` (one Notebook activity, `Ingest_Bronze`).
- Validation notebook `NB_Olist_Bronze_Validation`, QA notebook `NB_Olist_Incremental_QA`, monitoring notebook `NB_Olist_Bronze_Monitoring`.
- Metadata tables: `bronze_ingestion_config`, `bronze_ingestion_log`, `bronze_validation_results`.
- Documents: `bronze_architecture.md`, `bronze_data_contracts.md`, this report.

## Run evidence

### Run 1 — manual notebook run

| Field | Value |
|---|---|
| Batch ID | 2e7f6d7e-3bbe-45d8-b710-9291f4395976 |
| Load mode | full |
| When | 2026-12-02 19:50–19:51 UTC (2026-12-03 00:50 PKT) |
| Result | 9 successful, 0 failed |

### Run 2 — pipeline run

| Field | Value |
|---|---|
| Pipeline run ID | f2d5e02b-0287-4631-bbd5-f9c639f27849 |
| Batch ID | 9a95700e-305b-4a7a-919c-35b9d4e3f1d9 |
| Load mode | full |
| When | 2026-12-02 20:13–20:14 UTC, duration 1 min 34 sec |
| Result | 9 successful, 0 failed |

### Run 3 — config-fix re-run (manual notebook run)

| Field | Value |
|---|---|
| Batch ID | cf28f0c2-42e7-446c-8c55-d28aca70b36e |
| Load mode | full |
| When | 2026-12-03 (notebook history, 2:40 PM PKT) |
| Result | 9 successful, 0 failed |
| Purpose | Rebuild `bronze_ingestion_config` with the Session 3.7 improvement (required_columns + correct load_strategy) |

## Row counts — source vs Bronze (all three runs identical)

| Bronze table | Source rows | Bronze rows | Missing cols | Unexpected cols |
|---|---|---|---|---|
| bronze_customers | 99,441 | 99,441 | none | none |
| bronze_geolocation | 1,000,163 | 1,000,163 | none | none |
| bronze_order_items | 112,650 | 112,650 | none | none |
| bronze_order_payments | 103,886 | 103,886 | none | none |
| bronze_order_reviews | 99,224 | 99,224 | none | none |
| bronze_orders | 99,441 | 99,441 | none | none |
| bronze_products | 32,951 | 32,951 | none | none |
| bronze_sellers | 3,095 | 3,095 | none | none |
| bronze_category_translation | 71 | 71 | none | none |

Bronze preserves the source exactly, including duplicates and missing values. Nothing was cleaned in this phase.

## Validation

`NB_Olist_Bronze_Validation` — **9/9 PASS, 0 failed**. Results saved in `bronze_validation_results`. For every table: Bronze rows = source rows, no missing metadata columns.

## Incremental QA (Session 3.8)

`NB_Olist_Incremental_QA` on the isolated table `qa_incremental_orders` (real Bronze tables untouched):

- Initial rows: 100
- Final rows: 101
- Updated records: 1
- Inserted records: 1
- Result: **"SUCCESS: Incremental MERGE QA passed."**

## Monitoring (Session 3.9)

`NB_Olist_Bronze_Monitoring` on `bronze_ingestion_log` (27 rows, 3 batches):

- 3 batches, 9 datasets each, 9 successful / 0 failed in all three.
- Per table: 3 runs, 3 successful, 0 failed.
- Failure/drift list: **empty** — no failed loads, no unexpected columns.

## Schema drift

No drift detected. In both full loads, `missing_columns` and `unexpected_columns` were empty for all 9 tables. The drift check is automated in the monitoring notebook (section 3).

## Data contracts

Full contract table in `bronze_data_contracts.md` (and `bronze_ingestion_config`): 9 files, required columns, keys, load strategy. Upsert is disabled for geolocation (no unique key) and reviews (`review_id` not unique).

**Config check — verified 2026-12-03:** `SELECT * FROM bronze_ingestion_config` shows `required_columns` filled for all 9 rows and `load_strategy` = upsert for 7 tables, full_snapshot only for geolocation and reviews.

## Known limitations

- Upsert disabled for geolocation and reviews (no reliable unique key).
- No live change feed (historical CSV snapshots, not CDC). A purchase-timestamp watermark alone would miss later status updates, so complete change capture is not claimed.
- Bronze keeps all source problems (duplicates, missing values, impossible timestamps). They are fixed in Silver (Phase 4).
- FAILFAST read mode: one malformed row fails the whole file; fallback is PERMISSIVE with dropped rows counted and reported.

## Evidence checklist

All 9 screenshots captured 2026-12-03 and saved under `E:\Olist-Intelligent-Analytics-AI\reports\evidence\phase_3\` (copies also in the project evidence folder):

1. [x] Fabric workspace (Lakehouse, notebooks, pipeline)
2. [x] Lakehouse Files — all 9 source files
3. [x] Lakehouse Tables — all 9 Bronze tables
4. [x] Successful pipeline execution (note: screenshot 04 shows the notebook run history — retake from the pipeline run history for a true pipeline shot)
5. [x] Ingestion configuration table
6. [x] Ingestion log table
7. [x] Bronze validation results
8. [x] Incremental MERGE QA results
9. [x] Monitoring notebook output
