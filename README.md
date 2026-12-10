# Olist Intelligent Commerce Analytics & AI Platform

**IDS Assignments 3+4 — Introduction to Data Science, Bahria University Lahore**
**Student:** Muhammad Aoun (BSCS, 6th semester)
**Submission:** 11 Dec 2026 · **Presentation & Viva:** 14 Dec 2026
**Specialization:** Track 1 — Data Engineering (official)
**Extensions:** Machine Learning · MLOps · GenAI
**Repository:** https://github.com/dev-aoun/Olist-Intelligent-Analytics-AI

> **Business question:** which orders arrive late — and what does lateness cost
> in reviews?
>
> **Short answer:** late orders average **2.57 stars vs 4.29 on-time**. A model
> finds **68%** of late orders before delivery, flags **21,077 high-risk
> orders** for triage, and is weakening over time — so retraining should be
> considered. Customer reviews can be searched by question, with every answer
> copied from real reviews and cited.

---

## Contents

- [1. What this project is](#1-what-this-project-is)
- [2. The dataset](#2-the-dataset)
- [3. Architecture](#3-architecture)
- [4. Phase by phase](#4-phase-by-phase)
  - [Phases 1–2 — Setup & exploration](#phases-1-2--setup--exploration)
  - [Phase 3 — Bronze ingestion](#phase-3--bronze-ingestion)
  - [Phase 4 — Silver cleaning](#phase-4--silver-cleaning)
  - [Phase 5 — Gold star schema](#phase-5--gold-star-schema)
  - [Phase 6 — Power BI model, report & optimization](#phase-6--power-bi-model-report--optimization)
  - [Phase 7 — Statistical testing](#phase-7--statistical-testing)
  - [Phase 8 — ML late-delivery prediction](#phase-8--ml-late-delivery-prediction)
  - [Phase 9 — MLOps monitoring & governance](#phase-9--mlops-monitoring--governance)
  - [Phase 10 — GenAI review intelligence (RAG)](#phase-10--genai-review-intelligence-rag)
  - [Phase 11 — Integration audit](#phase-11--integration-audit)
  - [Phase 12 — Decision memo & executive deck](#phase-12--decision-memo--executive-deck)
  - [Phase 13 — GitHub & submission](#phase-13--github--submission)
- [5. Key results (all verified)](#5-key-results-all-verified)
- [6. Repository structure](#6-repository-structure)
- [7. How to reproduce — step by step](#7-how-to-reproduce--step-by-step)
- [8. Evidence map](#8-evidence-map)
- [9. AI use](#9-ai-use)
- [10. Limits & future work](#10-limits--future-work)

---

## 1. What this project is

Olist is a Brazilian marketplace that connects small sellers to customers across
Brazil. This project acts as a consultant's end-to-end data solution for Olist's
leadership: ingest the public Olist data, clean and model it, build a Power BI
report, test whether late delivery hurts reviews, predict late delivery before
it happens, monitor the model over time, and make the review text searchable
with a retrieval system.

The official specialization is **Track 1 — Data Engineering**. Machine
learning, MLOps monitoring and GenAI are extensions built on top of it. The
project is historical data only (2016–2018) — nothing here is a live system.

**Grading components covered:** pipeline & data modelling (Fabric + Python),
analysis & statistical rigor, Power BI model/report/optimization evidence,
specialization track, executive presentation, live viva, process evidence and
documentation.

---

## 2. The dataset

Source: Brazilian E-Commerce Public Dataset by Olist
(Kaggle: `olistbr/brazilian-ecommerce`). Nine CSVs, Sep 2016 – Oct 2018
(data ends 17 Oct 2018).

| Table | Rows | What it holds |
|---|---|---|
| orders | 99,441 | Order header, status, purchase/approval/delivery timestamps |
| order items | 112,650 | One row per item in an order (price, freight) |
| products | 32,951 | Product catalog, category, dimensions, weight |
| sellers | 3,095 | Seller location |
| customers | 99,441 | Customer location (96,096 unique customers) |
| payments | 103,886 | Payment type, installments, value |
| reviews | 99,224 | Review score, title, message, timestamps |
| geolocation | 1,000,163 | Zip-code latitude/longitude |
| category translation | 71 | Portuguese → English category names |

**Headline numbers:** total item value **R$ 13,591,643.70** · total freight
**R$ 2,251,909.54** · total payment value **R$ 16,008,872.12** · delivered
orders **96,478** · late delivered **7,826** (late rate **8.11%**) · average
delivery **12.56 days** (median 10.2) · average delay **−11.88 days** (orders
arrive ~11 days early on average) · average review score **4.09**.

**Order statuses:** delivered 96,478 · shipped 1,107 · canceled 625 ·
unavailable 609 · invoiced 314 · processing 301 · created 5 · approved 2.
**Payment types:** CREDIT_CARD 76,795 · BOLETO 19,784 · VOUCHER 5,775 ·
DEBIT_CARD 1,529 · NOT_DEFINED 3.

### Data-quality findings (handled honestly, not hidden)

- **Geolocation:** 261,831 exact duplicate rows removed in Silver
  (1,000,163 → 738,332).
- **`review_id` is NOT unique** (1,603 duplicates). Reviews are keyed by
  `review_record_key` everywhere in this project.
- **610 products** missing category/name/description/photos.
- **189 impossible timestamps** (166 carrier date before purchase, 23 delivered
  before carrier).
- **Review text is sparse:** titles 88.34% missing, messages 58.70% missing —
  only ~41% of reviews have text. That caps what the GenAI layer can answer.
- **7,827 orders flagged late, but only 7,826 delivered-late** (1 flagged
  order was not delivered).

---

## 3. Architecture

```
9 CSVs (Kaggle)
   │
   ▼
BRONZE  — Lakehouse LH_Olist_Commerce, Files/bronze_source
          Pipeline PL_Olist_Bronze_Ingestion · 9/9 ingested · validation 9/9
   │
   ▼
SILVER  — cleaned tables + quality checks
          Pipeline PL_Olist_Silver_Transformation · 11/11 · validation 9/9
   │
   ▼
GOLD    — star schema (8 tables)
          Pipeline PL_Olist_Gold_Modeling · 43/43 checks · validation 32/32
   │
   ▼
POWER BI — semantic model SM_Olist_Intelligent_Analytics (Direct Lake)
           21 tables · 81 DAX measures · 18 relationships · 5 RLS roles
           Report RPT_Olist_Intelligent_Analytics (4 pages)
   │
   ├─► STATISTICS  (Phase 7)      ─► ML (Phase 8) ─► MLOPS (Phase 9)
   │
   └─► GENAI RAG   (Phase 10)     ─► INTEGRATION AUDIT (Phase 11)
```

**Fabric workspace:** `Olist-Intelligent-Analytics-AI`
**Lakehouse:** `LH_Olist_Commerce`
**Environment:** `Olist_ML_Environment` (Spark 4.1, Delta 4.2, xgboost 2.1.4,
shap 0.54.1, sentence-transformers 6.3.0, faiss-cpu 1.16.1)
**Local:** Python 3.14.6, pandas 2.3.3

Every stage has its own pipeline and its own validation notebook. Validation
notebooks fail fast — if any check fails, the run stops. No pipeline runs on a
schedule (the data is a historical snapshot, by design).

---

## 4. Phase by phase

### Phases 1–2 — Setup & exploration

Project scaffold, Python virtual environment, the 9 CSVs in `data/raw/`,
configuration and logging utilities, an architecture document, a requirements
map, a README skeleton, an AI usage log and `.gitignore`. Exploratory analysis
produced the dataset inventory, quality audit and relationship validation.
**Verification:** pytest **3/3 passed**.

Key files: `notebooks/01_dataset_audit.py`,
`notebooks/02_exploratory_analysis.py`, `src/config/`, `src/utils/`,
`requirements.txt`.

### Phase 3 — Bronze ingestion

All 9 CSVs loaded into Lakehouse `LH_Olist_Commerce` (`Files/bronze_source`)
by pipeline `PL_Olist_Bronze_Ingestion`. Config fix verified: upsert for 7
tables, full snapshot only for geolocation and reviews. An incremental-load QA
was demonstrated on an isolated table (`qa_incremental_orders`: 100 → 101
rows) — this is QA evidence only, not full change-data-capture.
**Verification:** ingestion 9/9 (twice), validation **9/9 PASS**.

Key files: `notebooks/NB_Olist_Bronze_Ingestion.py`,
`notebooks/NB_Olist_Bronze_Ingestion_fixed.py`,
`notebooks/NB_Olist_Bronze_Monitoring.py`,
`notebooks/NB_Olist_Bronze_Validation.py`,
`notebooks/NB_Olist_Incremental_QA.py`.
Evidence: `reports/evidence/phase_3/` (9 screenshots).

### Phase 4 — Silver cleaning

Nine Silver tables plus `silver_data_quality_results`,
`silver_transformation_log` and `silver_validation_results`. Rules enforced:
Bronze is never modified; no record deleted without a documented reason; never
deduplicate on `customer_unique_id`; never assume `review_id` is unique; no
post-delivery information is used as an ML feature later.
**Verification:** 11/11 transformations, 26 quality checks (0 FAIL, 4
warnings), validation **9/9 PASS**. Pipeline
`PL_Olist_Silver_Transformation` succeeded.

Key files: `notebooks/NB_Olist_Silver_Transformations.py`,
`notebooks/NB_Olist_Silver_Validation.py`,
`notebooks/NB_Olist_Silver_Profiling.py`.
Evidence: `reports/evidence/phase_4/` (8 screenshots).

### Phase 5 — Gold star schema

Eight Gold tables:

| Table | Rows | Grain |
|---|---|---|
| `dim_customer` | 99,441 | one row per customer |
| `dim_seller` | 3,095 | one row per seller |
| `dim_product` | 32,951 | one row per product |
| `dim_date` | 1,315 | one row per date (2016-09-04 → 2020-04-09) |
| `fact_orders` | 99,441 | one row per order |
| `fact_order_items` | 112,650 | per order + item |
| `fact_order_payments` | 103,886 | per order + payment sequence |
| `fact_order_reviews` | 99,224 | per distinct review record |

Surrogate keys are xxhash64; date keys are integer YYYYMMDD; key 0 is the
unknown-date row. Gold derives `estimated_days` and `delay_days` from
timestamps. `late_delivery_flag` is Integer 1/0/null — null means undelivered
and never counts as on-time.
**Verification:** modelling **43/43 PASS**, independent validation **32/32
PASS**. Pipeline `PL_Olist_Gold_Modeling` succeeded.

Key files: `notebooks/NB_Olist_Gold_Modeling.py`,
`notebooks/NB_Olist_Gold_Validation.py`,
`docs/architecture/gold_star_schema.md`,
`docs/data_dictionary/gold_data_dictionary.md`.
Evidence: `reports/evidence/phase_5/` (11 files).

### Phase 6 — Power BI model, report & optimization

**Semantic model** `SM_Olist_Intelligent_Analytics` (Direct Lake): 21 tables,
**81 DAX measures** (43 core + 10 ML + 21 monitoring + 7 RAG), **18
relationships** (16 original + 2 ML), no fact-to-fact lines. Six monitoring
tables and three RAG tables are disconnected by design (different grains).
Money is BRL (R$). Calculated columns include `customer_region` (from state)
and `Year-Month`/`YearMonthNum`; `dim_date` is marked as the date table.

**Row-level security — 5 region roles** (filtering physical `customer_state`,
because Direct Lake RLS cannot use the calculated `customer_region`):

| Role | States |
|---|---|
| RLS_North | AC, AP, AM, PA, RO, RR, TO |
| RLS_Northeast | AL, BA, CE, MA, PB, PE, PI, RN, SE |
| RLS_Central_West | DF, GO, MT, MS |
| RLS_Southeast | ES, MG, RJ, SP |
| RLS_South | PR, RS, SC |

> Runtime test was **not** done: Fabric "Test as role" does not work with
> Single Sign-On (SSO). Roles were verified by inspecting their definitions.
> This is recorded as a known gap, not claimed as tested.

**Report** `RPT_Olist_Intelligent_Analytics` — Pages 1–3 are the core report
(Executive Overview, Sales & Operations, Customer & Quality); Page 4
(`04 ML and AI`) is an extension page for the ML/MLOps/GenAI work.

**Optimization — before vs after** (Performance Analyzer, warm cache,
10 Dec 22:57 PKT):

| Visual / check | Before | After |
|---|---|---|
| Total Orders by order_status | 912 ms | 245 ms |
| Total Sales by customer_region | 709 ms | 313 ms |
| Slicers (region / status / year) | 907 / 601 / 959 ms | 216 / 308 / 213 ms |
| Total Orders by year | 863 ms | 306 ms |
| Total Sales by Year-Month | 449 ms | 304 ms |
| KPI cards | 761 / 898 / 489 / 871 ms | 290 / 292 / 170 / 265 ms |
| Best Practice Analyzer issues | 160 issues, 9 rules | All cleared |

Model size after optimization: **33.63 MB** (no "before" size was measured —
not invented). Cold-cache runs of 3–4 s are Direct Lake cache warm-up, not a
model problem.

Key files: `notebooks/NB_Olist_Phase6_Schema_Audit.py`,
`docs/architecture/powerbi_semantic_model.md`,
`docs/data_dictionary/powerbi_measures_dictionary.md`,
`powerbi/phase_6/RPT_Olist_Intelligent_Analytics.pbix`,
`powerbi/phase_8_ML/RPT_Olist_Intelligent_Analytics_ML.pbix`.
Evidence: `reports/evidence/phase_6/` (19 files).

### Phase 7 — Statistical testing

**Question:** do late deliveries get worse reviews?
**Dataset:** 95,824 eligible orders (delivered, known late flag, valid review
1–5). All 5 tests significant after Holm correction.

| Test | Result |
|---|---|
| Welch t-test | t = −89.38, df = 8308.14, mean difference **−1.73**, 95% CI (−1.77, −1.69), **Cohen's d −1.45** |
| Mann–Whitney U | U = 150,680,825.5, rank-biserial −0.554 |
| Spearman correlation (delay days vs score) | rho = −0.176 (weak but significant) |
| Chi-square (late vs low review) | chi2 = 12,700.55, df 1, Cramér's V 0.364 |
| Chi-square (across 24 states) | chi2 = 1,564.11, df 23, Cramér's V 0.128 |

**Group means:** late orders — mean review **2.57** (median 2.0), low-review
rate **54%**, mean delay **+8.76 days**. On-time orders — mean review **4.29**
(median 5.0), low-review rate **9%**, mean delay **−13.71 days**. Highest
late rate by state: AL **23.9%**. Delay days alone explain little
(Spearman −0.18) — the late/on-time split matters most. That is why the ML
model in Phase 8 needed more features than delay alone.
**Verification:** validation **12/12 PASS**. Pipeline
`PL_Olist_Statistical_Analysis` succeeded.

Key files: `notebooks/NB_Olist_Statistical_Analysis.py`,
`notebooks/NB_Olist_Statistical_Validation.py`,
`docs/technical_appendix/phase_7_statistical_analysis_report.md`.
Evidence: `reports/evidence/phase_7/` (6 files).

### Phase 8 — ML late-delivery prediction

**Target:** `late_delivery_flag` (8.11% late). **Split:** time-based 70/10/20
by purchase date — train 67,529 / validation 9,647 / test 19,294. The
threshold was tuned on validation only; test was never used for decisions.

**Features — 27, leakage-safe** (24 numeric + 3 categorical). Allowed:
purchase/approval-time facts only (item counts and values, freight, payment
aggregates, estimated days, product/seller/category counts, customer region,
purchase month/day/hour). Forbidden: delivery days, delay days, delivery
dates, order status, and all review data.

**Model comparison (test set):**

| Model | PR-AUC | ROC-AUC | F1 (tuned) | Precision (tuned) | Recall (tuned) |
|---|---|---|---|---|---|
| **Logistic Regression (best)** | **0.0985** | **0.7298** | **0.1839** | **10.6%** | **68.0%** |
| XGBoost | 0.0959 | 0.6422 | 0.1548 | 9.9% | 35.3% |
| Random Forest | 0.0905 | 0.6833 | 0.1663 | 11.1% | 32.9% |
| Dummy (stratified) | 0.0537 | 0.5072 | 0.1005 | — | — |
| Dummy (most frequent) | 0.0529 | 0.5000 | 0.0000 | — | — |

Best model by test PR-AUC: **Logistic Regression** (threshold 0.5629).
Confusion matrix at tuned threshold: TN 12,440 · FP 5,833 · FN 327 · TP 694.
Batch scores: **96,470 orders, 21,077 high-risk (21.8%)**. MLflow experiment
`Olist_ML_Late_Delivery` (15 runs); registered model `Olist_Late_Delivery_Best`
(version 3).

**SHAP top features:** estimated_days 0.389 · freight_per_item 0.154 ·
region Southeast 0.147 · region Northeast 0.086 · distinct_sellers 0.054.

**Honest reading:** PR-AUC 0.0985 is low (test base rate 5.29%, so ~1.9× base
rate). Late delivery is mostly decided after purchase by the carrier — the
model cannot see that. Use it for **triage**, not auto-decisions.
**Verification:** validation **13/13 PASS**. Pipeline `PL_Olist_ML_Modeling`
succeeded after the environment fix (`%pip` is disabled in pipeline runs, so
libraries live in `Olist_ML_Environment`).

Key files: `notebooks/NB_Olist_ML_Modeling.py`,
`notebooks/NB_Olist_ML_Validation.py`,
`docs/architecture/ml_architecture.md`,
`docs/data_dictionary/ml_data_dictionary.md`.
Evidence: `reports/evidence/phase_8/` (6 files).

### Phase 9 — MLOps monitoring & governance

Retrospective temporal stability analysis on the 2016–2018 data — **not** live
monitoring, no live endpoint, no real-time drift.

- **Data drift (PSI):** earliest 80% vs latest 20% of features, all 27
  features. Result: **5 SIGNIFICANT / 1 MODERATE / 21 LOW**. Top PSI:
  `purchase_month` 6.893 (an artifact of the temporal 80/20 split, not a data
  problem), `estimated_days` 0.383, `order_freight_value` /
  `items_total_freight` 0.255, `freight_per_item` 0.216. One MODERATE:
  `dominant_category` 0.169.
- **Performance:** 23 monthly periods. **13/23 months below review
  thresholds** (PR-AUC < 0.0788 in 8 months; F1 < 0.14712 in 13 months).
- **Health:** 96,470 scored orders, 21,077 high-risk, 0 missing/invalid
  probabilities.
- **Governance:** model `Olist_Late_Delivery_Best` v3, threshold 0.5629,
  artifact + metadata present. Status **REVIEW_REQUIRED**. Recommendation
  **RETRAINING_CONSIDERATION** — advisory only, never automatic retraining.

**Verification:** validation **23/23 PASS**. Pipeline
`PL_Olist_ML_Monitoring` succeeded (all 4 notebooks).
Page 4 of the Power BI report shows the drift donut, PSI chart, monthly
performance lines, health table and execution table (latest-run filters
applied).

Key files: `notebooks/NB_Olist_ML_Data_Drift_Monitoring.py`,
`notebooks/NB_Olist_ML_Performance_Monitoring.py`,
`notebooks/NB_Olist_ML_Model_Governance.py`,
`notebooks/NB_Olist_ML_Production_Validation.py`.
Evidence: `reports/evidence/phase_9/` (6 screenshots + README).

### Phase 10 — GenAI review intelligence (RAG)

A **local, extractive** RAG system over the Portuguese review text. No
generative LLM, no paid API, no live service.

1. **Prepare:** 40,968 reviews have text (41.3% of 99,224) → **40,950 chunks**
   (sentence chunking, 700 chars; 18 reviews dropped as empty after cleaning).
2. **Embed & index:** multilingual model
   `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, 384-dim
   embeddings, FAISS index with **40,950 vectors** (640 batches in 5m27s).
   The model files were downloaded and uploaded to Lakehouse Files because
   HuggingFace rate-limited the notebook download (HTTP 429).
3. **Answer:** 15 starter questions → retrieved real reviews → answers copy
   exact sentences from retrieved reviews, each cited with
   `review_record_key`. No evidence → `NO_EVIDENCE`.
4. **Curate (by hand):** each question's top-10 reviews were inspected and
   only genuinely relevant ones kept. Relevant counts: QA01 9/10, QA02 10/10,
   QA03 8/10, QA04 6/10, QA05 9/10, QA06 8/10, QA07 10/10, QA08 10/10,
   QA09 4/10, QA10 6/10, QA11 6/10, QA12 2/10, QA13 9/10, QA14 3/10,
   QA15 1/10. Hardest questions were narrow ones (tracking, late + damaged
   together).
5. **Evaluate:** Recall@5 **0.6056** · Recall@10 **1.0** · MRR **0.8689** ·
   nDCG@10 **0.8883** · factuality **1.0** (0/75 unsupported sentences).
   Recall@10 = 1.0 by construction (relevant reviews were curated from the
   retrieved top 10); Recall@5, MRR and nDCG are the informative metrics.
   Factuality proves answers copy cited reviews — it does not prove the
   reviews themselves are true.
6. **Validate:** **25/25 checks PASS**. Pipeline `PL_Olist_GenAI_RAG`
   succeeded.

Key files: `notebooks/NB_Olist_GenAI_*.py` (9 files incl. TF-IDF fallback,
built but never run), `docs/architecture/phase_10_genai_architecture.md`,
`docs/data_dictionary/phase_10_genai_dictionary.md`.
Evidence: `reports/evidence/phase_10/` (5 screenshots + final PDF + README).

### Phase 11 — Integration audit

One audit notebook re-read the real tables and re-checked Gold, statistics,
ML, monitoring and GenAI against the verified values — plus a manual checklist
for things code cannot check (report pages, RLS, filing).
**Result: 63/63 checks PASS, 0 FAIL** (Gold 19 · Phase 7 7 · Phase 8 11 ·
Phase 9 15 · Phase 10 11). Run `1737d293`, 10 Dec 2026.

Key files: `notebooks/NB_Olist_Phase11_Integration_Checks.py`,
`docs/technical_appendix/phase_11_integration_checklist.md`.
Evidence: `reports/evidence/phase_11/`.

### Phase 12 — Decision memo & executive deck

- **Decision memo** (`docs/decision_memo/decision_memo.md`, 1 page): use the
  model for triage only; consider retraining under documented human review;
  keep the RAG tool internal and extractive.
- **Technical appendix** (`docs/technical_appendix/technical_appendix.md`,
  2 pages): methods, formulas, environment, run IDs, AI use, limits.
- **Executive deck** (`Olist_Deck_BEST_2026-12-10.pptx`, 14 slides): follows
  the brief's suggested flow — title, executive summary (answer first),
  business context, data landscape, architecture diagram, data model, two key
  insights with real charts, dashboard walkthrough, optimization before/after,
  specialization deep-dive, recommendations, risks, appendix.

### Phase 13 — GitHub & submission

Repository cleaned (secrets scanned — none found), notebooks, docs, evidence,
BEST deck and PBIX pushed. Submission is the GitHub link pasted in a Notepad
file. Commit `1e4d11b` (10 Dec 2026) added Phases 9–12 (59 files).

---

## 5. Key results (all verified)

| Area | Result |
|---|---|
| Late rate | 8.11% (7,826 of 96,478 delivered) |
| Review gap (late vs on-time) | 2.57 vs 4.29 · diff −1.73 · Cohen's d −1.45 |
| Best model | Logistic Regression · PR-AUC 0.0985 · ROC-AUC 0.7298 · F1 0.1839 |
| Precision / recall | 10.6% / 68.0% (threshold 0.5629) |
| High-risk orders | 21,077 of 96,470 (21.8%) |
| Drift | 5 SIGNIFICANT / 1 MODERATE / 21 LOW (27 features) |
| Low-performance months | 13 of 23 |
| Governance | REVIEW_REQUIRED · RETRAINING_CONSIDERATION (advisory) |
| RAG | Recall@5 0.6056 · Recall@10 1.0 · MRR 0.8689 · nDCG@10 0.8883 · factuality 1.0 |
| Integration audit | 63/63 PASS |
| Power BI | 81 measures · 21 tables · 18 relationships · 5 RLS roles · 33.63 MB |

---

## 6. Repository structure

```
├── data/                  # raw CSVs (gitignored — download from Kaggle) + documentation
├── notebooks/             # 31 Fabric notebooks (NB_Olist_*.py) + 6 Phase 1-2 scripts
├── docs/
│   ├── architecture/      # pipeline, star schema, ML, MLOps, GenAI docs
│   ├── data_dictionary/   # Gold/ML/monitoring/GenAI dictionaries + measures (81)
│   ├── decision_memo/     # 1-page decision memo
│   ├── technical_appendix/# phase reports + 2-page technical appendix
│   └── ai_usage_log/      # AI-use log
├── pipelines/             # 7 Fabric data pipelines (Bronze → GenAI)
├── powerbi/               # PBIX files (phase_6 + phase_8_ML)
├── reports/
│   ├── evidence/          # screenshots + run evidence, phases 3-11
│   ├── figures/           # EDA + Phase 7/8 charts
│   └── tables/            # Phase 2/6/8 tables
├── src/                   # config + logging utilities
├── tests/                 # pytest (3/3 passed)
├── Olist_Deck_BEST_2026-12-10.pptx   # 14-slide executive deck
└── requirements.txt
```

---

## 7. How to reproduce — step by step

### Step 1 — Get the data

1. Download the dataset from Kaggle: `olistbr/brazilian-ecommerce`.
2. Put the 9 CSVs in `data/raw/`. They are excluded from Git by
   `.gitignore`, so they never enter the repo.

### Step 2 — Set up Fabric

1. Create (or open) the Fabric workspace `Olist-Intelligent-Analytics-AI`.
2. Create the Lakehouse `LH_Olist_Commerce`.
3. Create the environment `Olist_ML_Environment` (Runtime 2.0, Spark 4.1):
   - xgboost is built in (2.1.4).
   - Add from the public PyPI repository, Full mode: `shap` 0.54.1,
     `sentence-transformers` 6.3.0, `faiss-cpu` 1.16.1.
   - Publish the environment and wait until every library shows Success.
4. Attach **both** the Lakehouse and the environment to every notebook.
   Without the Lakehouse, `spark.table(...)` fails; without the environment,
   `import faiss` fails. Do not use `%pip` inside notebooks — it is disabled
   in pipeline runs.

### Step 3 — Run the notebooks in order

Run each notebook fully, in this order, and check its PASS line before moving
on. Each notebook writes its own run log and validation table.

| Order | Notebook | What it does | Expected result |
|---|---|---|---|
| 1 | `NB_Olist_Bronze_Ingestion` | Load 9 CSVs to Bronze | 9/9 ingested |
| 2 | `NB_Olist_Bronze_Validation` | Check Bronze tables | 9/9 PASS |
| 3 | `NB_Olist_Silver_Transformations` | Clean → Silver | 11/11 |
| 4 | `NB_Olist_Silver_Validation` | Check Silver tables | 9/9 PASS |
| 5 | `NB_Olist_Gold_Modeling` | Build star schema | 43/43 PASS |
| 6 | `NB_Olist_Gold_Validation` | Independent Gold check | 32/32 PASS |
| 7 | `NB_Olist_Phase6_Schema_Audit` | Verify Gold schema for Power BI | Schema matches §Phase 6 |
| 8 | `NB_Olist_Statistical_Analysis` | 5 statistical tests | All significant after Holm |
| 9 | `NB_Olist_Statistical_Validation` | Check Phase 7 | 12/12 PASS |
| 10 | `NB_Olist_ML_Modeling` | Features + 5 models + SHAP + MLflow | LogReg best, PR-AUC 0.0985 |
| 11 | `NB_Olist_ML_Validation` | Check Phase 8 | 13/13 PASS |
| 12 | `NB_Olist_ML_Data_Drift_Monitoring` | PSI drift, 27 features | 5 SIG / 1 MOD / 21 LOW |
| 13 | `NB_Olist_ML_Performance_Monitoring` | Monthly performance + health | 23 months |
| 14 | `NB_Olist_ML_Model_Governance` | Governance + retraining advice | REVIEW_REQUIRED |
| 15 | `NB_Olist_ML_Production_Validation` | Check Phase 9 | 23/23 PASS |
| 16 | `NB_Olist_GenAI_Review_Preparation` | 40,950 review chunks | PASS |
| 17 | `NB_Olist_GenAI_Embeddings_Index` | Embeddings + FAISS index | 40,950 vectors, dim 384 |
| 18 | `NB_Olist_GenAI_RAG_Answering` | 15 questions, retrieve + answer | 15/15 with evidence |
| 19 | `NB_Olist_GenAI_RAG_Evaluation` | Recall/MRR/nDCG + factuality | **Run only after manual curation** |
| 20 | `NB_Olist_GenAI_Validation` | Check Phase 10 | 25/25 PASS |
| 21 | `NB_Olist_Phase11_Integration_Checks` | Re-check everything | **63/63 PASS** |

Notes:
- **Phase 10, step 19 needs manual curation first.** After notebook 18,
  inspect each question's retrieved reviews, keep only the genuinely relevant
  ones, and write the expected answer + relevant keys back to
  `genai_rag_qa_pairs`. Notebook 19 fails on purpose until curation is done.
- **Phase 10, step 17 needs the model files.** The multilingual embedding
  model is loaded from Lakehouse Files
  (`Files/phase_10_genai/model/`) because HuggingFace rate-limited the direct
  download. Upload the 11 model files there first (see
  `docs/architecture/phase_10_genai_architecture.md`).
- Re-running a notebook overwrites the same tables with the same values, so
  the numbers do not change — only run logs and validation tables gain rows.

### Step 4 — Run the pipelines

In Fabric, create one pipeline per phase (or use the definitions in
`pipelines/`), each with Notebook activities in the order above, connected by
green On-success arrows, no schedule:

`PL_Olist_Bronze_Ingestion` → `PL_Olist_Silver_Transformation` →
`PL_Olist_Gold_Modeling` → `PL_Olist_Statistical_Analysis` →
`PL_Olist_ML_Modeling` → `PL_Olist_ML_Monitoring` → `PL_Olist_GenAI_RAG`.

### Step 5 — Open the Power BI report

1. Open the semantic model `SM_Olist_Intelligent_Analytics` (Direct Lake).
2. Check: 21 tables, 81 measures, 18 relationships, 5 RLS roles.
3. Open the report `RPT_Olist_Intelligent_Analytics` (or the PBIX in
   `powerbi/`). Pages 1–3 are the core report; Page 4 is the ML/AI extension.
4. If the "High-Risk Orders by customer_region" chart shows all bars equal,
   check the `ml_late_delivery_scores → fact_orders` relationship:
   cardinality must be **One to many (1:\*)** with `fact_orders` on the One
   side, Active = Yes.

### Step 6 — Check the numbers

Run notebook 21 (`NB_Olist_Phase11_Integration_Checks`). If it prints
**63/63 PASS**, the whole build reproduces.

---

## 8. Evidence map

| Evidence | Where |
|---|---|
| Bronze / Silver / Gold screenshots | `reports/evidence/phase_3/` · `phase_4/` · `phase_5/` |
| Power BI model, RLS, optimization | `reports/evidence/phase_6/` (19 files) |
| Statistical tests + validation | `reports/evidence/phase_7/` |
| ML pipeline, SHAP, MLflow, validation | `reports/evidence/phase_8/` |
| Monitoring pipeline + Page 4 | `reports/evidence/phase_9/` (+ README) |
| RAG pipeline + Page 4 + final PDF | `reports/evidence/phase_10/` (+ README) |
| Integration audit output | `reports/evidence/phase_11/` |
| EDA + Phase 7/8 charts | `reports/figures/` |
| Phase 2/6/8 tables | `reports/tables/` |

Key run IDs: Gold rerun `0b0baf8c` · Phase 7 `bf386d11` · Phase 8 `87dcfc40` ·
Phase 9 drift `9ceff3f1` · Phase 10 NB2 `cfe18bab`, NB3 `f9cde384`, NB4
`7de73f5b`, NB5 `e5ac06be` · GenAI pipeline `8f6a0b18` · Phase 11 `1737d293`.

---

## 9. AI use

Muse and ChatGPT drafted code, prompts and documents. The student ran every
notebook and pipeline, pasted every output back for verification, fixed
environment and data errors, curated all 15 RAG questions by hand, and took
every modelling decision. No metric in this project was generated by AI alone
— each number came from a Fabric run and was checked against the real tables.
Full log: `docs/ai_usage_log/ai_usage_log.md`.

---

## 10. Limits & future work

- **Historical data only** (ends 17 Oct 2018). No live endpoint, no real-time
  monitoring, no automatic retraining, no customer-facing service.
- **Weak model.** Test PR-AUC 0.0985 — useful for triage, not auto-decisions.
- **No neural net built.** Deep learning was scoped but never implemented;
  it is future work (an MLP on the same 27 features, compared against the
  Logistic Regression baseline).
- **RAG is extractive only.** No generative LLM, no translation, no
  summarization. Recall@10 = 1.0 by construction.
- **RLS runtime test not done** (Fabric "Test as role" does not work with SSO).
- **Track 1 depth.** The official Data Engineering track has config-driven
  ingestion, data contracts and an incremental-load QA demo — but no
  production incremental loads, schema-drift handling, Delta time travel or
  V-Order comparison. Those are future work; ML and GenAI are the stronger
  parts of this build.
- **Future work:** retraining review (human decision), a generative extension
  only if a local model is approved, and the Track 1 hardening above.
