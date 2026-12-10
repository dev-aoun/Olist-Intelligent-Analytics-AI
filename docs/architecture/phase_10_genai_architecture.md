# Phase 10 — GenAI Review Intelligence (RAG): Architecture

**Project:** Olist Intelligent Commerce Analytics & AI
**Phase:** 10 — GenAI Review Intelligence (extractive RAG over customer reviews)
**Date built:** 2026-12-10 (evening)
**Status:** Complete. All 5 notebooks verified, pipeline succeeded, Power BI Page 4 built, final report PDF verified 2026-12-10 22:23 PKT.
**Specialisation:** Data Engineering (Track 1) is the official specialisation. GenAI/RAG is an extension, like ML (Phase 8) and MLOps (Phase 9).

## 1. What the system does

A user asks a question about Olist customer reviews. The system retrieves the most
relevant real review chunks and answers **only with exact sentences from those
reviews**, each sentence cited with its `review_record_key`. If the retrieved
evidence does not support an answer, the system returns `NO_EVIDENCE`.

It is **extractive, not generative**: there is no generative LLM, no paraphrase,
no translation, no invented explanation. It is **retrospective**: the reviews are
from 2016–2018, no new reviews arrive, nothing is retrieved in real time, and
there is no live customer-support service.

## 2. Components (in run order)

| # | Notebook / object | Output | Run ID (2026-12-10) | Result |
|---|---|---|---|---|
| 1 | `NB_Olist_GenAI_Review_Preparation` | `genai_review_chunks` (40,950 rows) | `c71d447c` (~19:01 PKT) | PASS |
| 2 | `NB_Olist_GenAI_Embeddings_Index` | embeddings (40,950 × 384), FAISS index (40,950 vectors), mapping + metadata | `cfe18bab` (~19:56 PKT) | PASS |
| 3 | `NB_Olist_GenAI_RAG_Answering` | `genai_rag_qa_pairs` (15 rows) | `f9cde384` (~20:02 PKT) | PASS |
| 4 | Manual curation (UPDATE statements) | `expected_answer` + `relevant_review_record_keys` filled for all 15 QA rows | — (~20:20–20:22 PKT) | 15/15 curated |
| 5 | `NB_Olist_GenAI_RAG_Evaluation` | `genai_rag_evaluation` (15 rows per run) | `7de73f5b` (~20:31 PKT) | PASS |
| 6 | `NB_Olist_GenAI_Validation` | `genai_phase10_validation_results` (25 rows) | `e5ac06be` (~20:45 PKT) | 25/25 PASS |
| 7 | Pipeline `PL_Olist_GenAI_RAG` | Re-runs NB1 → NB5 in order | `8f6a0b18` (~21:23 PKT) | SUCCEEDED, all 5 activities |

Notebook files: `~/workspace/your_files/olist-phase-10/NB_Olist_GenAI_*.py`
(also in the goal folder under `olist-phase-10/`).

## 3. Data flow

```
fact_order_reviews (99,224 records)
  → reviews with non-empty review_comment_message: 40,968 (41.3%)
  → clean + sentence-chunk (700 chars max) → 40,950 chunks
  → multilingual embeddings (384 dims) → FAISS IndexFlatIP (cosine)
  → 15 starter questions → top-10 retrieval per question
  → extractive answers (exact sentences + citations)
  → manual curation (relevant keys + one-sentence expected answer per question)
  → evaluation (Recall@5, Recall@10, MRR, nDCG@10, factuality)
  → validation (25 checks) → pipeline → Power BI Page 4
```

Key design rules (enforced in code, not just documented):

- **Citation key is `review_record_key`** (`silver_record_hash`), never `review_id`,
  because `review_id` is not unique (1,603 duplicates).
- **Late-delivery truth comes from `fact_orders.late_delivery_flag`** joined on
  `order_id`. Lateness is never inferred from review score or wording.
- **One review = one document; long messages are sentence-chunked.** Every retained
  review produced exactly one chunk (40,950 chunks from 40,950 reviews).
- **Curation-preserving rerun:** NB3 Cell 6 keeps a curated `expected_answer` and
  `relevant_review_record_keys` when the notebook reruns, so the pipeline rerun
  does not wipe curation.
- **No `%pip` in any notebook.** All libraries come from the attached environment
  `Olist_ML_Environment` (faiss-cpu 1.16.1, sentence-transformers 6.3.0, shap 0.54.1).

## 4. Model and index

- **Embedding model:** `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`
  (Portuguese reviews, so a multilingual model is required; an English-only model
  was explicitly rejected).
- **How it was loaded:** the notebook download from HuggingFace Hub failed at 0%
  (unauthenticated Hub rate limits; browser download hit HTTP 429). The same
  public model files (11 files, incl. `model.safetensors` 448 MB and
  `1_Pooling/config.json`) were downloaded on the PC and uploaded to Lakehouse
  Files `phase_10_genai/model/`. NB2/NB3 load the model from the local path
  `/lakehouse/default/Files/phase_10_genai/model`.
- **Embeddings:** 40,950 × 384, L2-normalised. **Index:** FAISS `IndexFlatIP`
  (inner product = cosine similarity on normalised vectors). **Mapping:**
  `faiss_position` → `chunk_id` + `review_record_key` (FAISS stores positions,
  not IDs).
- **Embedding run:** 640 batches in 5m 27s.
- **Files in the Lakehouse:** `Files/phase_10_genai/model/`,
  `Files/phase_10_genai/embeddings/review_embeddings.npy`,
  `Files/phase_10_genai/index/review_faiss.index`,
  `Files/phase_10_genai/metadata/review_id_mapping.json`,
  `Files/phase_10_genai/metadata/index_metadata.json`.

## 5. Questions and curation

15 starter questions (QA01–QA15) cover late-delivery low ratings, delivery delays,
damaged products, product quality, packaging, shipping problems, sellers and
communication, positive experiences, incomplete orders, wrong products,
refunds/returns, tracking, description mismatch, customer-service response time,
and late + damaged together.

Curation is mandatory before evaluation. For each question, the retrieved reviews
were read and only genuinely relevant records were kept; the expected answer is
one short sentence supported by those reviews. Relevant counts:

| QA | Relevant / 10 | QA | Relevant / 10 | QA | Relevant / 10 |
|---|---|---|---|---|---|
| QA01 | 9 | QA06 | 8 | QA11 | 6 |
| QA02 | 10 | QA07 | 10 | QA12 | 2 |
| QA03 | 8 | QA08 | 10 | QA13 | 9 |
| QA04 | 6 | QA09 | 4 | QA14 | 3 |
| QA05 | 9 | QA10 | 6 | QA15 | 1 |

Full curation record (expected answers, excluded reasons, keys):
`olist-phase-10/qa-curation-record.md`.

## 6. Evaluation results (latest NB4 run 7de73f5b)

| Metric | Value | What it means |
|---|---|---|
| Recall@5 | **0.6056** | 60.6% of the curated relevant reviews are in the top 5 retrieved |
| Recall@10 | **1.0** | All curated relevant reviews are in the top 10 |
| MRR | **0.8689** | The first relevant review is usually ranked 1st |
| nDCG@10 | **0.8883** | Ranking quality in the top 10 is high |
| Factuality rate | **1.0** | 0 unsupported sentences out of 75 answer sentences |

Per-question totals (latest run, 15 rows): Recall@5 9.08, Recall@10 15.00,
MRR 13.03, nDCG@10 13.33, factuality 15.00.

**Honest reading (must be stated in the viva and the deck):** Recall@10 is 1.0
**by construction**, because the relevant reviews were curated from the retrieved
top 10. Recall@5, MRR and nDCG@10 are the informative ranking metrics. The
system is good at finding the right review within 10 results, less reliable
within 5.

**Factuality check (auditable, extractive):** an answer sentence counts as
supported only if it carries a `[review_record_key:...]` citation, that key is in
the cited list, and the sentence text (whitespace/case normalised) appears
exactly in one of the cited review's stored chunks. This proves the answer
copies the source review; it does not prove the source review itself is true.

## 7. Validation (NB5, run e5ac06be): 25/25 PASS, 0 FAIL

Checks cover table existence, file existence, FAISS/mapping counts (40,950),
no empty chunks (0), unique QA IDs (15), zero uncurated questions, minimum QA
size (15), and SUCCESS run-log entries for all 4 upstream notebooks.
Validation deliberately fails until curation and evaluation are complete.

**Append-mode warning:** `genai_rag_evaluation` has **60 rows** (4 NB4 runs × 15:
one failed run, two interactive passes, one pipeline run). Every Power BI
evaluation measure and the Visual 5 table filter to the latest run only
(`MAX(evaluated_at)`). `genai_review_chunks` and `genai_rag_qa_pairs` are
overwrite tables (40,950 / 15 rows), so they need no latest-run filter.

## 8. Pipeline

`PL_Olist_GenAI_RAG` — 5 Notebook activities in order (Review Preparation →
Embeddings Index → RAG Answering → RAG Evaluation → Validation), green
On-success arrows, no schedule (historical snapshot, by design).

- First run ~21:00 PKT **failed at RAG Answering** with
  `ModuleNotFoundError: No module named 'faiss'` — the NB3 notebook was not
  attached to `Olist_ML_Environment`. Fix: attach `Olist_ML_Environment` to
  NB3 and NB5 (NB5 also imports faiss), save, rerun.
- Rerun **SUCCEEDED** ~21:23 PKT, run `8f6a0b18-9000-41e0-875b-760b0fce4c1a`:
  Embeddings Index 8m 42s, RAG Answering 4m 11s, RAG Evaluation 2m 40s,
  Validation 3m 12s. NB3 preserved curation on rerun (by design); NB4
  appended 15 more evaluation rows (60 total).

## 9. Power BI (Page 4 `04 ML and AI`, lower half)

- 3 tables added to `SM_Olist_Intelligent_Analytics`, **no relationships**
  (the QA key lists are JSON text, not joinable keys): `genai_review_chunks`,
  `genai_rag_qa_pairs`, `genai_rag_evaluation`. Model now has 21 tables.
- 7 measures in `_Measures` (total measures now **81**): RAG Review Chunks,
  RAG Reviews with Text, RAG QA Questions, RAG Recall@5, RAG Recall@10,
  RAG MRR, RAG Factuality. The 4 evaluation measures filter to the latest run
  only; nDCG@10 has no separate measure (shown in the evaluation table).
- 5 visuals: 5 cards (40,950 / 15 / 0.6056 / 1.0000 / 1.0000), chunks by
  review score, chunks by late delivery, 15 questions + expected answers table,
  evaluation per question table (latest run only, 15 rows).
- Two post-export fixes were found by reviewing the final PDF and fixed the
  same night: (1) the Page 2 High-Risk Orders by region chart was broken
  again — the `ml_late_delivery_scores → fact_orders` relationship had
  `fact_orders` as the Many side, so the region filter could not flow;
  fixed by changing Cardinality to One to many (1:*); (2) the Page 4
  evaluation table showed sums of 4 runs — fixed with the latest-run filter
  on `evaluated_at`. Final PDF re-exported 2026-12-10 22:23 PKT and verified:
  all 4 pages correct.
- The short guide's Step 4 RAG text box was not added to Page 4. The Phase 9
  disclaimer at the top of the page ("Retrospective analysis on 2016–2018
  data — not live monitoring") still stands.

## 10. What this is not

- Not a live chatbot, not a customer-support service, not real-time retrieval.
- Not a generative model: nothing is written by an LLM; every answer sentence
  is copied from a real review.
- Not TF-IDF: TF-IDF fallback notebooks were built while HuggingFace was
  rate-limited, but **never run**. The shipped system uses real multilingual
  embeddings.
- Not proof that late delivery causes low ratings: Phase 7 shows association
  (late mean review 2.57 vs on-time 4.29), RAG shows what customers *say*.

## 11. Files

- Notebooks, review, instructions, curation record, outputs, Power BI guide:
  `~/workspace/your_files/olist-phase-10/` (goal copies under
  `~/workspace/goals/olist-end-to-end-analytics-project/files/olist-phase-10/`)
- Evidence: `olist-phase-10-evidence.zip` (pipeline run, Page 2 fixed chart,
  Page 4 fixed evaluation table, final PDF)
- Destinations on the PC: notebooks → project folder `notebooks/` (Phase 13);
  this doc → `docs\architecture\`
