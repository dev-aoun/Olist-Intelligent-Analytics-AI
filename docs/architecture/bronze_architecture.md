# Bronze Architecture — Olist

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Layer:** Bronze (raw landing layer)
**Lakehouse:** LH\_Olist\_Commerce
**Workspace:** Olist-Intelligent-Analytics-AI
**Fabric trial capacity:** 60-day trial (66 days left at creation)

## Principle

Bronze stores the data **exactly as it arrived** — no cleaning, no fixing, no dropping rows. If a row is wrong, it stays wrong in Bronze and gets fixed in Silver. That way we can always prove what the source really said.

Two rules follow from that:

1. Every column is stored as **text (string)**. A value that looks like a number today might arrive as text tomorrow — Bronze never breaks on types.
2. Every row carries 3 technical columns: `source_file`, `ingestion_timestamp`, `ingestion_batch_id`. So any row can be traced back to the file and the load run it came from.

## Components

| Item | Name | What it does |
| --- | --- | --- |
| Workspace | Olist-Intelligent-Analytics-AI | Holds everything for this project |
| Lakehouse | LH\_Olist\_Commerce | Stores Files and Tables |
| Source folder | Files/bronze\_source | The 9 original CSVs, unchanged |
| Ingestion notebook | NB\_Olist\_Bronze\_Ingestion | Reads the CSVs, writes the Bronze tables |
| Pipeline | PL\_Olist\_Bronze\_Ingestion | Runs the ingestion notebook on a schedule or on demand |
| Validation notebook | NB\_Olist\_Bronze\_Validation | Checks every Bronze table against its source |
| QA notebook | NB\_Olist\_Incremental\_QA | Proves the MERGE upsert works, on a separate test table |
| Monitoring notebook | NB\_Olist\_Bronze\_Monitoring | Reads the log and reports load health |

## Data flow

```
9 CSVs (Kaggle Olist)
   → Files/bronze_source
   → NB_Olist_Bronze_Ingestion (PySpark, Delta)
   → 9 bronze_* Delta tables (Tables)
   → bronze_ingestion_config + bronze_ingestion_log
   → NB_Olist_Bronze_Validation → bronze_validation_results
   → NB_Olist_Bronze_Monitoring (reads the log)
```

The pipeline `PL_Olist_Bronze_Ingestion` runs the same ingestion notebook with base parameters `source_folder = Files/bronze_source`, `load_mode = full`, `batch_id` empty (auto-generated).

## The 9 Bronze tables

| Bronze table | Source rows | Key | Load |
| --- | --- | --- | --- |
| bronze\_customers | 99,441 | customer\_id | upsert |
| bronze\_geolocation | 1,000,163 | — | full only |
| bronze\_order\_items | 112,650 | order\_id + order\_item\_id | upsert |
| bronze\_order\_payments | 103,886 | order\_id + payment\_sequential | upsert |
| bronze\_order\_reviews | 99,224 | — | full only |
| bronze\_orders | 99,441 | order\_id | upsert |
| bronze\_products | 32,951 | product\_id | upsert |
| bronze\_sellers | 3,095 | seller\_id | upsert |
| bronze\_category\_translation | 71 | product\_category\_name | upsert |

## Metadata tables

| Table | Rows | Purpose |
| --- | --- | --- |
| bronze\_ingestion\_config | 9 (one per file) | The contract: file, table, enabled flag, load strategy, key, upsert support, required columns |
| bronze\_ingestion\_log | 27 (9 tables × 3 full loads) | One row per table per run: batch, mode, status, source/target rows, columns seen, missing/unexpected columns, start/finish, error |
| bronze\_validation\_results | 9 | One row per table: source rows vs Bronze rows, missing metadata columns, PASS/FAIL |
| qa\_incremental\_orders | 101 | Isolated QA table for the MERGE test (not a Bronze table) |

## How the engine works

- **Metadata-driven:** one `TABLE_CONFIG` list drives all 9 tables. Adding a file means adding one entry, not new code.
- **Full load:** overwrites the table with the complete snapshot (`mergeSchema` on, so a new column is accepted).
- **Upsert:** Delta MERGE — matched rows update, new rows insert. Before merging, the engine checks the source has no duplicate keys.
- **Contract check:** every file must contain its required columns. If one is missing, that table fails with a named error; the other tables still load. The read uses `FAILFAST`, so a malformed row fails the file instead of silently dropping data.
- **Per-table safety:** each table is wrapped in its own try/except. A failure is logged and the run continues; at the end the notebook raises an error if any table failed, so the pipeline shows FAILED.
- **Audit:** every run writes its results to `bronze_ingestion_log` with a fresh `batch_id`.

## Monitoring

Two levels:

1. **Dataset level** — `NB_Olist_Bronze_Monitoring` reads `bronze_ingestion_log`: latest batch summary, per-table run history, and a drift/failure list (rows where status = FAILED or `unexpected_columns` is not empty).
2. **Orchestration level** — the Fabric pipeline run history and the Monitoring hub show whether the pipeline itself succeeded and how long it took.

## Known limitations

- **No upsert for geolocation and reviews.** Geolocation has no unique key; `review_id` is not unique (1,603 rows share an id). Both load full only.
- **No live change feed.** The source is historical CSV snapshots, not CDC. An `order_purchase_timestamp` watermark alone would miss later updates to an existing order's status, so we do not claim complete change capture.
- **FAILFAST is strict.** One malformed row fails the whole file. If that ever happens, the fallback is `PERMISSIVE` mode — and the dropped rows must be counted and reported, never ignored silently.
- **Bronze keeps duplicates and bad values.** Geolocation has 261,831 exact duplicate rows; 610 products miss category/name/description/photos; 13 categories have no English translation; 189 timestamps are impossible (carrier date before purchase, or delivered before carrier date). All of this is fixed in Silver, not here.