# Phase 10 — GenAI Review Intelligence (RAG): Technical Report

**Project:** Olist Intelligent Commerce Analytics & AI
**Phase:** 10 — GenAI Review Intelligence
**Date:** 2026-12-10
**Status:** Complete and verified. Notebooks 5/5 PASS, validation 25/25 PASS,
pipeline SUCCEEDED, Power BI Page 4 built, final report PDF verified 22:23 PKT.
**Author role:** Senior data scientist (executor/reviewer). The work follows the
plan the user supplied; the code is Muse's clean rebuild (the pasted plan code
was not runnable — see §6).

## 1. Purpose

Olist has 99,224 reviews, but only 40,968 (41.3%) contain review text, and that
text is mostly Portuguese. Phase 10 asks: can a retrieval system answer real
questions about these reviews **using only the reviews themselves** — no
invented text, no generative model — and can we measure how well it retrieves?

The answer is a local, extractive RAG system: embed the reviews, index them
with FAISS, retrieve the top 10 chunks per question, and answer with exact
review sentences, each cited. Then measure retrieval quality (Recall@k, MRR,
nDCG) and factuality (does every answer sentence really come from a cited
review?) on 15 hand-curated questions.

## 2. Method (short version)

1. **Prepare (NB1):** take `fact_order_reviews` rows with non-empty
   `review_comment_message`, join `fact_orders.late_delivery_flag` on
   `order_id`, clean the text, sentence-chunk (700 chars). Result: 40,950
   chunks in `genai_review_chunks` (18 reviews dropped as empty after
   cleaning, 0.04%).
2. **Embed + index (NB2):** load `paraphrase-multilingual-MiniLM-L12-v2`
   from local Lakehouse files, embed all chunks (384 dims, normalised),
   build a FAISS `IndexFlatIP` (40,950 vectors). 640 batches, 5m 27s.
3. **Retrieve + answer (NB3):** for each of 15 starter questions, retrieve
   the top 10 chunks and build an extractive answer from exact sentences
   with `[review_record_key:...]` citations. 15/15 questions got evidence.
4. **Curate:** read the retrieved reviews for each question, keep only the
   genuinely relevant ones, write one expected-answer sentence per question.
   All 15 curated and verified saved.
5. **Evaluate (NB4):** Recall@5, Recall@10, MRR, nDCG@10 per question, plus
   the factuality check on all 75 answer sentences.
6. **Validate (NB5):** 25 checks on tables, files, index counts, curation
   completeness and run logs.
7. **Pipeline + Power BI:** `PL_Olist_GenAI_RAG` reruns NB1–NB5; Page 4 of
   the report shows the RAG cards, corpus charts and the two RAG tables.

## 3. Results

### 3.1 Corpus

| Fact | Value |
|---|---|
| Review records | 99,224 |
| Reviews with text | 40,968 (41.3%) |
| Chunks saved | 40,950 (1 per review; 18 dropped as empty after cleaning) |
| Empty chunks | 0 |
| Invalid late flags | 0 |
| Embedding dimension | 384 |
| FAISS vectors | 40,950 |
| Embedding batches / time | 640 / 5m 27s |

The corpus is U-shaped by score: most chunks come from 5-star reviews
(~22K) and 1-star reviews (~8K). Most reviewed orders arrived on time;
late orders are a small part of the corpus.

### 3.2 Retrieval and factuality (latest NB4 run 7de73f5b, 15 questions)

| Metric | Mean | Comment |
|---|---|---|
| Recall@5 | **0.6056** | The informative ranking metric |
| Recall@10 | **1.0** | 1.0 by construction (see §4) |
| MRR | **0.8689** | First relevant review usually ranked 1st |
| nDCG@10 | **0.8883** | High ranking quality in the top 10 |
| Factuality rate | **1.0** | 0 unsupported sentences out of 75 |

Per-question Recall@5 ranges from 0.50 (QA02, QA03, QA06, QA07) to 0.83
(QA04). The hardest questions are the narrow ones: QA12 (tracking, 2
relevant reviews) and QA15 (late + damaged together, 1 relevant review) —
the system cannot retrieve what barely exists in the corpus.

### 3.3 Curation

Relevant reviews per question (out of 10 retrieved): QA01 9, QA02 10,
QA03 8, QA04 6, QA05 9, QA06 8, QA07 10, QA08 10, QA09 4, QA10 6, QA11 6,
QA12 2, QA13 9, QA14 3, QA15 1. The wide questions (delays, sellers,
positive experiences) retrieve almost all-relevant sets; the narrow
questions (tracking, late + damaged) retrieve mostly irrelevant reviews.
That is a real finding about the corpus, not a failure of the method:
customers rarely write about tracking, and rarely mention damage and
lateness in the same review.

### 3.4 Validation and pipeline

- NB5 validation: **25/25 PASS, 0 FAIL** (run `e5ac06be`).
- Pipeline `PL_Olist_GenAI_RAG`: first run failed at RAG Answering with
  `ModuleNotFoundError: No module named 'faiss'` (NB3 was not attached to
  `Olist_ML_Environment`); after attaching the environment to NB3 and NB5,
  the rerun **SUCCEEDED** (run `8f6a0b18`, ~21:23 PKT; Embeddings 8m 42s,
  Answering 4m 11s, Evaluation 2m 40s, Validation 3m 12s).
- Power BI: 3 tables added (disconnected), 7 measures, 5 visuals on Page 4;
  5 cards verified (40,950 / 15 / 0.6056 / 1.0000 / 1.0000); evaluation
  table filtered to the latest run (15 rows; totals 9.08 / 15.00 / 13.03 /
  13.33 / 15.00). Final PDF re-exported 22:23 PKT, all 4 pages verified.

## 4. Honest interpretation (read before the viva)

1. **Recall@10 = 1.0 is by construction.** The relevant reviews were picked
   from the retrieved top 10 during curation, so all of them are in the top
   10 by definition. Do not present it as a model achievement. The honest
   metrics are Recall@5 (0.6056), MRR (0.8689) and nDCG@10 (0.8883).
2. **Factuality 1.0 means the answers copy the reviews.** The check proves
   every answer sentence appears in a cited review. It does not prove the
   review itself is true — a customer can be wrong, and the system repeats
   them faithfully.
3. **The system answers 15 questions, not any question.** A new question
   needs new retrieval and new curation; there is no evaluated claim about
   arbitrary questions.
4. **The model download story is part of the result.** HuggingFace Hub
   rate-limited the notebook download (HTTP 429), so the same public model
   files were uploaded to the Lakehouse and loaded locally. The model is
   unchanged; only the loading path differs. The TF-IDF fallback that was
   built during the outage was never run and is not part of the shipped
   system.
5. **This is retrospective.** Reviews end in 2018. Nothing here monitors
   live orders or serves live customers.

## 5. Viva questions and one-line answers

- *"Is this a chatbot?"* — No. It is extractive retrieval: it copies real
  review sentences with citations. There is no generative LLM.
- *"Why is Recall@10 1.0?"* — Because the relevant reviews were curated
  from the top 10. Recall@5 (0.6056) is the real ranking result.
- *"Why only 41% of reviews?"* — 58.7% of reviews have no message text.
  Titles are 88% missing and cannot substitute for the message.
- *"Why a multilingual model?"* — The reviews are Portuguese. An
  English-only model would embed them badly.
- *"Why did the download fail?"* — Unauthenticated HuggingFace Hub rate
  limits (HTTP 429). The same public model files were uploaded to the
  Lakehouse and loaded locally instead.
- *"Can it answer any question?"* — Only the 15 curated questions are
  evaluated. A new question needs new retrieval and curation.

## 6. Build notes (what went wrong and what was fixed)

- **NB2 model download failed** (~19:08 PKT): `model.safetensors` (471 MB)
  failed at 0% from HuggingFace Hub; browser download hit HTTP 429.
  Fixed by uploading the 11 model files to Lakehouse
  `Files/phase_10_genai/model/` and changing `MODEL_NAME` to the local path.
  A typo (`MMODEL_NAME`) in the user's pasted copy was also fixed.
- **NB4 agg bug** (~20:24 PKT): Muse's code passed 5 separate dicts to
  PySpark `agg()` — `AssertionError: all exprs should be Column`. Fixed to
  one dict, then to named aliases after the first rerun printed mislabelled
  means (Spark dict-agg returns columns in hash order, not dict order).
  The saved table was always correct; only the printed labels were wrong.
  Corrected means: Recall@5 0.6056, Recall@10 1.0, MRR 0.8689, nDCG@10
  0.8883, factuality 1.0.
- **Pipeline faiss error** (~21:00 PKT): NB3 was not attached to
  `Olist_ML_Environment`. Fixed by attaching the environment to NB3 and NB5.
- **Page 2 region chart** (found in the final PDF review): the
  `ml_late_delivery_scores → fact_orders` relationship had `fact_orders`
  as the Many side, so the region filter could not flow. Fixed by changing
  Cardinality to One to many (1:*); verified in the re-exported PDF.
- **Page 4 evaluation table** (found in the final PDF review): the table
  summed 4 NB4 runs (60 rows). Fixed with the latest-run filter on
  `evaluated_at`.
- The supplied ChatGPT plan had good design but unrunnable code (mangled
  imports, truncated cells, undefined constants, a double-`spark.table()`
  bug, only 9 of 15 questions). Muse rebuilt all 5 notebooks cleanly; the
  review is in `phase10-plan-review.md`. The TF-IDF fallback built during
  the HuggingFace outage was never run.

## 7. Files and destinations

| File | Destination on the PC |
|---|---|
| `phase_10_genai_architecture.md` (this report's companion) | `docs\architecture\` |
| `phase_10_genai_dictionary.md` | `docs\data_dictionary\` |
| `phase_10_genai_rag_report.md` (this file) | `docs\technical_appendix\` |
| `powerbi_measures_dictionary.md` (updated: 81 measures) | `docs\data_dictionary\` (replace old copy) |
| `olist-phase-10-evidence.zip` | `reports\evidence\phase_10\` |
| Final report PDF `RPT_Olist_Intelligent_Analytics__1.pdf` | `powerbi\` (report export, 2026-12-10 22:23 PKT) |
| Notebooks `NB_Olist_GenAI_*.py` | project folder `notebooks/` (Phase 13 Git push) |
