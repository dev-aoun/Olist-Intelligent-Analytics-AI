# Phase 10 — GenAI Review Intelligence (RAG): Evidence mapping

**Date:** 2026-12-10 (evening). All files below are the final verified evidence.
Extract into `E:\Olist-Intelligent-Analytics-AI\reports\evidence\phase_10\`.

| # | File in this ZIP | What it proves |
|---|---|---|
| 01 | `01_pipeline_run_succeeded.png` | Pipeline `PL_Olist_GenAI_RAG` run `8f6a0b18` SUCCEEDED ~21:23 PKT — all 5 activities: Embeddings Index 8m 42s, RAG Answering 4m 11s, RAG Evaluation 2m 40s, Validation 3m 12s |
| 02 | `02_page4_rag_full.png` | Page 4 `04 ML and AI` after the RAG build — 5 RAG cards correct (40.95K / 15 / 0.6056 / 1.0000 / 1.0000), 2 corpus bar charts, 2 RAG tables |
| 03 | `03_page2_region_chart_fixed.png` | Page 2 High-Risk Orders by customer_region chart FIXED after the Cardinality change to One to many — Southeast longest, then Northeast, South, Central-West, North, no (Blank) bar |
| 04 | `04_page4_eval_table_fixed.png` | Page 4 RAG evaluation table with the latest-run filter applied — 15 rows, per-question values correct (QA01 0.56, QA02 0.50, QA03 0.50, QA04 0.83), totals 9.08 / 15.00 / 13.03 / 13.33 / 15.00 |
| 05 | `05_final_report.pdf` | Final report export `RPT_Olist_Intelligent_Analytics`, 4 pages, exported 2026-12-10 22:23 PKT, all 4 pages verified correct by Muse |

## Key numbers (all verified from real runs)

- Chunks: 40,950 (40,968 reviews with text, 18 dropped as empty)
- FAISS vectors: 40,950, embedding dim 384
- QA questions: 15, all curated
- Latest NB4 run 7de73f5b: Recall@5 0.6056, Recall@10 1.0, MRR 0.8689, nDCG@10 0.8883, factuality 1.0 (0/75 unsupported)
- NB5 validation: 25/25 PASS, run e5ac06be
- Evaluation table has 60 rows (4 NB4 runs × 15) — latest-run filter is essential
- Model totals: 21 tables, 81 measures
