# Phase 10 — GenAI Review Intelligence (RAG): Data Dictionary

**Project:** Olist Intelligent Commerce Analytics & AI
**Phase:** 10 — GenAI Review Intelligence
**Date built:** 2026-12-10 (evening)
**Source system:** Fabric Lakehouse `LH_Olist_Commerce`, environment `Olist_ML_Environment`
**Status:** Complete. NB5 validation 25/25 PASS; pipeline `PL_Olist_GenAI_RAG` SUCCEEDED 2026-12-10 ~21:23 PKT.

## 1. Output tables

### 1.1 `genai_review_chunks` — one row per chunk (overwrite table)

40,950 rows. One chunk per review (every retained review produced exactly one
chunk; chunk size 700 characters; 40,968 reviews had text, 18 dropped as empty
after cleaning, 0.04%).

| Column | Type | Description |
|---|---|---|
| chunk_id | STRING | `sha256(review_record_key + "::" + chunk_index)` — unique per chunk |
| review_record_key | STRING | Citation/join key = `silver_record_hash` from `fact_order_reviews`. `review_id` is NOT the key (not unique). |
| order_id | STRING | Order the review belongs to (join to `fact_orders` for late-delivery truth) |
| review_score | INT | 1–5 star score from the review |
| late_delivery_flag | INT | 1 = late, 0 = on-time, NULL = undelivered (from `fact_orders`, never inferred from text/score) |
| review_creation_date | STRING | Review creation timestamp, stored as string |
| chunk_index | INT | 0-based index of the chunk inside the review (always 0 in this build) |
| chunk_count | INT | Total chunks for the review (always 1 in this build) |
| chunk_text | STRING | Cleaned review text of this chunk (Portuguese, original language) |
| char_count | INT | Character count of `chunk_text` |
| processed_at | TIMESTAMP | Notebook run timestamp (UTC) |

### 1.2 `genai_rag_qa_pairs` — one row per question (overwrite table)

15 rows (QA01–QA15). Saved by NB3; curation filled `expected_answer` and
`relevant_review_record_keys` by UPDATE after NB3 ran.

| Column | Type | Description |
|---|---|---|
| qa_id | STRING | `QA01` … `QA15` (unique) |
| question | STRING | Starter question (English) |
| expected_answer | STRING | One short sentence, written during curation, supported by the relevant reviews. NULL before curation. |
| relevant_review_record_keys | STRING | JSON-encoded list of `review_record_key` values judged relevant during curation. NULL before curation. |
| retrieved_review_record_keys | STRING | JSON-encoded list of the top-10 retrieved `review_record_key` values, in rank order |
| answer_text | STRING | Extractive answer: exact sentences from retrieved reviews, each with a `[review_record_key:...]` citation |
| cited_review_record_keys | STRING | JSON-encoded list of keys actually cited in `answer_text` |
| answer_status | STRING | `ANSWERED` (evidence found) or `NO_EVIDENCE` |
| retrieval_run_id | STRING | NB3 run ID (`f9cde384` interactive; pipeline rerun appends its own run) |
| processed_at | TIMESTAMP | Notebook run timestamp (UTC) |

### 1.3 `genai_rag_evaluation` — one row per question per NB4 run (append table)

**60 rows = 4 NB4 runs × 15 questions.** Latest-run filtering is mandatory in
Power BI and in docs. Runs: one failed run (~20:24 PKT, rows saved before the
agg error), `55d1c381` (~20:26), `7de73f5b` (~20:31, the verified run),
pipeline run (~21:17). All 4 runs have identical values (same QA data).

| Column | Type | Description |
|---|---|---|
| evaluation_run_id | STRING | NB4 run ID |
| evaluated_at | TIMESTAMP | NB4 run timestamp (UTC) — filter key for the latest run |
| qa_id | STRING | `QA01` … `QA15` |
| recall_at_5 | DOUBLE | Relevant reviews in top 5 ÷ total relevant reviews for this question |
| recall_at_10 | DOUBLE | Relevant reviews in top 10 ÷ total relevant reviews |
| reciprocal_rank | DOUBLE | 1 ÷ rank of the first relevant retrieved review |
| ndcg_at_10 | DOUBLE | nDCG@10 with binary relevance |
| answer_sentence_count | INT | Sentences in the answer (5 per question, 75 total) |
| unsupported_sentence_count | INT | Sentences failing the factuality check (0 in the latest run) |
| factuality_rate | DOUBLE | Supported sentences ÷ all sentences (1.0 in the latest run) |
| factuality_status | STRING | `SUPPORTED` / `PARTIAL` / `UNSUPPORTED` |

Latest-run means (run `7de73f5b`): Recall@5 0.6056, Recall@10 1.0,
MRR 0.8689, nDCG@10 0.8883, factuality 1.0.
Latest-run sums (15 rows): 9.08 / 15.00 / 13.03 / 13.33 / 15.00.

### 1.4 `genai_rag_run_log` — one row per notebook execution (append table)

| Column | Type | Description |
|---|---|---|
| run_id | STRING | Notebook run ID |
| notebook_name | STRING | Notebook that wrote the row |
| started_at | TIMESTAMP | Run start (UTC) |
| completed_at | TIMESTAMP | Run end (UTC) |
| status | STRING | `SUCCESS` / `FAILED` |
| rows_written | INT | Rows the notebook wrote |
| details | STRING | Short run summary |

### 1.5 `genai_phase10_validation_results` — one row per check (append table)

25 rows per NB5 run (25/25 PASS, 0 FAIL, run `e5ac06be`).

| Column | Type | Description |
|---|---|---|
| validation_run_id | STRING | NB5 run ID |
| checked_at | TIMESTAMP | Check timestamp (UTC) |
| check_name | STRING | Check name, e.g. `evaluation_rows_exist`, `qa_curated`, `faiss_index_count` |
| status | STRING | `PASS` / `FAIL` |
| observed_value | STRING | Value found |
| expected_value | STRING | Value required |
| details | STRING | Check description |

## 2. Lakehouse Files (not tables)

| Path | Contents |
|---|---|
| `Files/phase_10_genai/model/` | 11 model files uploaded from the PC (incl. `model.safetensors` 448 MB, `1_Pooling/config.json`) — the public `paraphrase-multilingual-MiniLM-L12-v2` model, loaded locally after HuggingFace Hub rate-limited the notebook download (HTTP 429) |
| `Files/phase_10_genai/embeddings/review_embeddings.npy` | Embedding matrix (40,950 × 384), L2-normalised |
| `Files/phase_10_genai/index/review_faiss.index` | FAISS `IndexFlatIP`, 40,950 vectors, dim 384 |
| `Files/phase_10_genai/metadata/review_id_mapping.json` | `faiss_position` → `chunk_id` + `review_record_key` |
| `Files/phase_10_genai/metadata/index_metadata.json` | Model name, dimension, vector count, run ID |

## 3. Curation reference (all 15 questions verified saved 2026-12-10 ~20:20–20:22 PKT)

| qa_id | Question (short) | Relevant / 10 | Expected answer (short) |
|---|---|---|---|
| QA01 | Why low ratings when late? | 9 | Late deliveries, often by weeks, with no explanation, updates or response |
| QA02 | Problems with delivery delays? | 10 | Deliveries very late, no satisfaction about the delay |
| QA03 | Damaged products? | 8 | Products arrive damaged/defective, customers ask for exchange |
| QA04 | Product quality complaints? | 6 | Quality is bad and leaves much to be desired |
| QA05 | Packaging? | 9 | Often good and protective, sometimes needs to be better |
| QA06 | Delivery/shipping problems? | 8 | Mismatches, lost and wrong products, confusing delivery info |
| QA07 | Sellers and communication? | 10 | Sellers are great and communicative, but dialogue can fail |
| QA08 | Positive experiences? | 10 | Satisfaction with products, delivery and seller service |
| QA09 | Incomplete orders? | 4 | Missing items or parts in the order |
| QA10 | Wrong products? | 6 | Received a different product than ordered |
| QA11 | Refunds / returns? | 6 | Refund requested or given, return process described |
| QA12 | Tracking? | 2 | Tracking info missing or not updated |
| QA13 | Description mismatch? | 9 | Product differs from the description or photos |
| QA14 | Customer-service response time? | 3 | Slow or no response from the store/seller |
| QA15 | Late + damaged together? | 1 | Only 1 review mentions both damage and lateness |

Full record with keys and exclusion reasons:
`olist-phase-10/qa-curation-record.md`. Review 6 of QA01 was excluded because
it recommends the store despite the delay and does not explain low ratings.

## 4. Power BI additions (semantic model `SM_Olist_Intelligent_Analytics`)

Tables added (disconnected, no relationships): `genai_review_chunks`,
`genai_rag_qa_pairs`, `genai_rag_evaluation`. Model totals now: **21 tables**
(8 Gold + 4 ML + 6 monitoring + 3 RAG), **81 measures** (43 + 10 + 21 + 7).

The 7 Phase 10 measures (in `_Measures`; the 4 evaluation measures filter to
the latest run only via their own `VAR _latest = MAX(evaluated_at)`):

| Measure | Definition | Format | Expected |
|---|---|---|---|
| RAG Review Chunks | `COUNTROWS(genai_review_chunks)` | Whole number | 40,950 |
| RAG Reviews with Text | `DISTINCTCOUNT(genai_review_chunks[review_record_key])` | Whole number | 40,950 |
| RAG QA Questions | `COUNTROWS(genai_rag_qa_pairs)` | Whole number | 15 |
| RAG Recall@5 | `AVERAGE(recall_at_5)` latest run | Decimal, 4 | 0.6056 |
| RAG Recall@10 | `AVERAGE(recall_at_10)` latest run | Decimal, 4 | 1.0000 |
| RAG MRR | `AVERAGE(reciprocal_rank)` latest run | Decimal, 4 | 0.8689 |
| RAG Factuality | `AVERAGE(factuality_rate)` latest run | Decimal, 4 | 1.0000 |

nDCG@10 (0.8883) has no separate measure; it appears in the evaluation table.

Page 4 visuals (lower half): 5 cards (40,950 / 15 / 0.6056 / 1.0000 / 1.0000),
chunks by review score, chunks by late delivery, 15 questions + expected
answers table, evaluation per question table (latest run only, 15 rows;
totals 9.08 / 15.00 / 13.03 / 13.33 / 15.00). The Step 4 RAG text box from the
short guide was not added to the page.

## 5. Naming and grain notes

- Grain of `genai_review_chunks` is one chunk; grain of `genai_rag_qa_pairs`
  and `genai_rag_evaluation` is one question (per run for evaluation).
- `review_record_key` is the only safe review key. Never join on `review_id`.
- `evaluated_at` / `monitored_at` timestamps are UTC (notebooks use
  `datetime.now(timezone.utc)`); chat times are PKT (UTC+5).
- `late_delivery_flag` is Integer 1/0/NULL (same as Gold `fact_orders`).
  NULL = undelivered, never counts as on-time.
- Review text is Portuguese in the source; no translation is stored anywhere.
