# Bronze Data Contracts — Olist

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Layer:** Bronze (raw, as received)
**Lakehouse:** LH\_Olist\_Commerce
**Workspace:** Olist-Intelligent-Analytics-AI
**Status:** Active — verified against 2 full loads (batches `2e7f6d7e-3bbe-45d8-b710-9291f4395976` and `9a95700e-305b-4a7a-919c-35b9d4e3f1d9`)

## What is a data contract?

A contract is a written promise for each source file. It says:

- which columns **must** be in the file,
- which column (or columns) is the **key** — the ID that makes a row unique,
- how the file is loaded — **full** (replace everything) or **upsert** (update old rows, add new ones).

If a file breaks its contract, the load for that file **fails on purpose** and the failure is written in `bronze_ingestion_log`. The other files still load. Nothing is silently dropped.

## The 9 contracts

All Bronze columns are stored as **text (string)**. Types are fixed later, in Silver. That is on purpose: a type change in the source file cannot break the Bronze load.

| Source file | Bronze table | Primary key | Load strategy | Required columns |
| --- | --- | --- | --- | --- |
| olist\_customers\_dataset.csv | bronze\_customers | customer\_id | upsert | customer\_id, customer\_unique\_id, customer\_zip\_code\_prefix, customer\_city, customer\_state |
| olist\_geolocation\_dataset.csv | bronze\_geolocation | — (none) | full only | geolocation\_zip\_code\_prefix, geolocation\_lat, geolocation\_lng, geolocation\_city, geolocation\_state |
| olist\_order\_items\_dataset.csv | bronze\_order\_items | order\_id + order\_item\_id | upsert | order\_id, order\_item\_id, product\_id, seller\_id, shipping\_limit\_date, price, freight\_value |
| olist\_order\_payments\_dataset.csv | bronze\_order\_payments | order\_id + payment\_sequential | upsert | order\_id, payment\_sequential, payment\_type, payment\_installments, payment\_value |
| olist\_order\_reviews\_dataset.csv | bronze\_order\_reviews | — (none) | full only | review\_id, order\_id, review\_score, review\_comment\_title, review\_comment\_message, review\_creation\_date, review\_answer\_timestamp |
| olist\_orders\_dataset.csv | bronze\_orders | order\_id | upsert | order\_id, customer\_id, order\_status, order\_purchase\_timestamp, order\_approved\_at, order\_delivered\_carrier\_date, order\_delivered\_customer\_date, order\_estimated\_delivery\_date |
| olist\_products\_dataset.csv | bronze\_products | product\_id | upsert | product\_id, product\_category\_name, product\_name\_lenght, product\_description\_lenght, product\_photos\_qty, product\_weight\_g, product\_length\_cm, product\_height\_cm, product\_width\_cm |
| olist\_sellers\_dataset.csv | bronze\_sellers | seller\_id | upsert | seller\_id, seller\_zip\_code\_prefix, seller\_city, seller\_state |
| product\_category\_name\_translation.csv | bronze\_category\_translation | product\_category\_name | upsert | product\_category\_name, product\_category\_name\_english |

Every Bronze table also carries 3 technical columns, added by the ingestion notebook:

| Column | Meaning |
| --- | --- |
| source\_file | which CSV the row came from |
| ingestion\_timestamp | when the row was loaded |
| ingestion\_batch\_id | which load run it belongs to |

The contract is also stored as a table: `bronze_ingestion_config` (one row per file, with the key, the strategy and the required columns).

## Why upsert is off for 2 files

- **bronze\_geolocation** — no column (or combination) is unique. The same zip prefix appears many times with different coordinates. A MERGE needs a unique key, so upsert is disabled; it loads full every time.
- **bronze\_order\_reviews** — `review_id` is **not** unique (1,603 rows share an id). A MERGE on it could update the wrong row. Upsert is disabled; it loads full every time.

## Schema drift — what it is, and what happens

Schema drift = the source file changes shape. Four things can happen:

| What changed | What our engine does | Where you see it |
| --- | --- | --- |
| **A new column appears** | Full load: the column is accepted (schema evolution on) and the table grows. Upsert: same, through the MERGE. | `bronze_ingestion_log.unexpected_columns` lists the new column name |
| **A required column is missing** | That table's load **fails**. The error names the missing column. The other 8 tables still load. | `bronze_ingestion_log` — status FAILED, `error_message` names the column |
| **A column is renamed** | Same as missing: the old name is missing (fail) and the new name is unexpected (logged). | FAILED row + `unexpected_columns` |
| **A column's values change type** | Nothing breaks — Bronze stores everything as text. The fix happens in Silver, where we cast to the right type. | Silver notebook (Phase 4) |

## Drift check — current status

Checked in all three full loads (manual run + pipeline run + config-fix re-run, 2026-12-03):

- `unexpected_columns` = empty for all 9 tables in both batches.
- `missing_columns` = empty for all 9 tables in both batches.
- **No schema drift detected so far.**

The drift check is automated: section 3 of `NB_Olist_Bronze_Monitoring` lists every log row where `status = FAILED` or `unexpected_columns` is not empty. An empty result there means "no drift, no failures".

## What to do when drift is found

1. Look at `bronze_ingestion_log` for the failed or unexpected row.
2. New column: decide if Silver needs it. If yes, update the contract table and the Silver notebook; if no, leave it in Bronze (harmless).
3. Missing/renamed column: fix the source file, or update the contract (required columns) if the change is real and permanent — then re-run the load.
4. Never edit the Bronze tables by hand. Fix the contract, re-run the notebook, and the log becomes the evidence.