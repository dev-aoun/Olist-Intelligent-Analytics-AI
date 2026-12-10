# Technical Appendix — Olist Intelligent Commerce Analytics & AI Platform

**IDS Assignments 3+4 | Muhammad Aoun, BSCS, Bahria University Lahore | 11 Dec 2026**
**Repository:** https://github.com/dev-aoun/Olist-Intelligent-Analytics-AI

## 1. Methods (what was built, in order)

**Pipeline (Fabric).** Nine Olist CSVs (99,441 orders, 112,650 items, 99,224
reviews, 2016–2018) were ingested into Lakehouse `LH_Olist_Commerce`
(Bronze, 9/9, validation 9/9), cleaned into Silver (11/11, validation 9/9;
geolocation deduplicated 1,000,163 → 738,332 rows), and modelled into Gold
(8 tables, 43/43 checks, independent validation 32/32). Gold is a star schema:
`dim_customer`, `dim_seller`, `dim_product`, `dim_date`, `fact_orders`,
`fact_order_items`, `fact_order_payments`, `fact_order_reviews`
(`review_record_key`, not `review_id`, is the review key — `review_id` is not
unique). Surrogate keys are xxhash64; date keys are integer YYYYMMDD.

**Semantic layer (Power BI, Direct Lake).** Model `SM_Olist_Intelligent_Analytics`:
21 tables, 81 DAX measures, 18 relationships (fact-to-fact: none), 5 row-level
security roles by region (filtering physical `customer_state`). Money is BRL
(R$). The 3-page core report (Pages 1–3) is extended by Page 4 (ML/AI).
Optimisation: Best Practice Analyzer 160 issues cleared, model 33.63 MB,
Performance Analyzer warm-cache timings (e.g. order_status visual 912 → 245 ms).

**Statistics (Phase 7).** Eligible orders 95,824 (delivered, known late flag,
valid review 1–5). Tests, all significant after Holm correction: Welch t-test,
Mann–Whitney U, Spearman correlation, chi-square (late vs low review),
chi-square across states. Validation 12/12 PASS.

**Machine learning (Phase 8).** Target `late_delivery_flag` (8.11% late).
Time split 70/10/20 by purchase date (train 67,529 / validation 9,647 / test
19,294); threshold tuned on validation only. 27 leakage-safe features (24
numeric + 3 categorical; delivery dates, delay days, order status and all
review data forbidden). Models: Dummy (×2), Logistic Regression, Random Forest,
XGBoost. Best by test PR-AUC: Logistic Regression (PR-AUC 0.0985, ROC-AUC
0.7298, F1 0.1839 at threshold 0.563, precision 10.6%, recall 68.0%).
MLflow experiment `Olist_ML_Late_Delivery`; registered model
`Olist_Late_Delivery_Best` (v3). Batch scores: 96,470 orders, 21,077 high-risk
(21.8%). Validation 13/13 PASS.

**Monitoring (Phase 9).** Retrospective temporal stability analysis (not live):
earliest 80% vs latest 20% of features (PSI, 27 features), monthly performance
(23 months), health and governance. Result: 5 SIGNIFICANT / 1 MODERATE / 21 LOW
drift; 13/23 months below review thresholds; governance REVIEW_REQUIRED;
recommendation RETRAINING_CONSIDERATION (advisory only). Validation 23/23 PASS.

**GenAI (Phase 10).** Local extractive RAG over 40,950 review chunks (41.3% of
reviews have text). Multilingual embeddings (384-dim) + FAISS (40,950 vectors).
15 curated questions; answers copy exact sentences from cited reviews only.
Evaluation: Recall@5 0.6056, Recall@10 1.0, MRR 0.8689, nDCG@10 0.8883,
factuality 1.0 (0/75 unsupported). Validation 25/25 PASS.

**Integration (Phase 11).** One audit notebook re-checked Gold, statistics, ML,
monitoring and GenAI against verified values: **63/63 checks PASS, 0 FAIL**
(run 1737d293, 10 Dec 2026).

## 2. Key formulas

Late rate = late delivered ÷ delivered. Cohen's d = (mean_late − mean_on-time)
÷ pooled SD. PSI = Σ (actual% − expected%) × ln(actual% ÷ expected%), with
< 0.1 LOW, 0.1–0.25 MODERATE, > 0.25 SIGNIFICANT. Recall@k = relevant retrieved
in top k ÷ all relevant. MRR = mean(1 ÷ rank of first relevant). nDCG@10 =
DCG@10 ÷ ideal DCG@10 (binary relevance). Factuality = supported sentences ÷
all answer sentences; a sentence counts only if its citation key is cited and
its exact text appears in a stored chunk of that review. Review thresholds:
PR-AUC < 0.8 × 0.0985 (= 0.0788) or F1 < 0.8 × 0.1839 (= 0.14712) flags a month
for review.

## 3. Environment and reproducibility

Fabric workspace `Olist-Intelligent-Analytics-AI`; Lakehouse `LH_Olist_Commerce`;
environment `Olist_ML_Environment` (Spark 4.1, xgboost 2.1.4, shap 0.54.1,
sentence-transformers 6.3.0, faiss-cpu 1.16.1). Local Python 3.14.6, pandas
2.3.3. Key run IDs: Gold rerun 0b0baf8c; Phase 7 run bf386d11; Phase 8 run
87dcfc40; Phase 9 drift run 9ceff3f1; Phase 10 NB2 run cfe18bab, NB4 run
7de73f5b; Phase 11 run 1737d293. Pipelines: PL_Olist_Bronze_Ingestion,
PL_Olist_Silver_Transformation, PL_Olist_Gold_Modeling,
PL_Olist_Statistical_Analysis, PL_Olist_ML_Modeling, PL_Olist_ML_Monitoring,
PL_Olist_GenAI_RAG. All notebooks, docs and evidence are in the repository;
raw CSVs are excluded by `.gitignore` (Kaggle: olistbr/brazilian-ecommerce).
To reproduce: clone the repo, attach the Lakehouse and environment in Fabric,
run the notebooks in phase order — no pipeline reruns change the numbers,
because every notebook overwrites the same tables with the same values.

## 4. AI use and limits

AI assistants (Muse, ChatGPT) drafted code, prompts and documents; the student
ran every notebook and pipeline, pasted every output back for verification,
fixed environment and data errors, curated all 15 RAG questions by hand, and
took every modelling decision. No metric in this project was generated by AI
alone — each number was produced by a Fabric run and checked against the real
tables. Known limits: historical data only (ends 17 Oct 2018); no live
endpoint; weak model (PR-AUC 0.0985, triage only); RLS runtime test blocked by
SSO; no neural net built (DL is future work); RAG is extractive only, no
generative LLM; Recall@10 = 1.0 by construction (relevant reviews were curated
from the retrieved top 10).
