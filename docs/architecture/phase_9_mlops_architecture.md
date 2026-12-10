# Phase 9 — MLOps Productionization, Model Monitoring & Governance: Architecture

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Phase:** 9 — MLOps Productionization, Model Monitoring & Governance
**Date:** 2026-12-10
**Status:** Build complete (notebooks, pipeline, Power BI Page 4). Documentation written 2026-12-10.
**Official specialization:** Data Engineering, Track 1. ML/MLOps are extensions.
**Fabric workspace:** Olist-Intelligent-Analytics-AI · **Lakehouse:** LH_Olist_Commerce

## 1. Purpose

Phase 8 trained a late-delivery prediction model (Logistic Regression, test PR-AUC 0.0985, ROC-AUC 0.7298, tuned threshold 0.5629, registered as `Olist_Late_Delivery_Best` v3). Phase 9 answers the production question: **if this model ran over time, how would we know it was still working?**

It builds a monitoring system, not a live service:

- **Data drift (PSI):** have the input features changed between earlier and later orders?
- **Performance monitoring:** does the model still predict well in each calendar month?
- **Health monitoring:** are predictions complete, valid, and stable in volume and risk share?
- **Governance:** is the model identity, version, threshold, and artifact recorded, and is a review triggered when drift or performance crosses a threshold?
- **Validation:** do all monitoring outputs pass explicit checks before anyone trusts them?

## 2. Honest limitation — retrospective, not live

Olist data is historical (2016–2018). There is no live endpoint, no incoming orders, and no real-time monitoring. Phase 9 is a **retrospective temporal stability analysis**: the same monitoring code that would run in production, executed over historical data to prove the design works and to show what it would have flagged.

Nothing in this phase claims live production monitoring, a live prediction service, or automatic retraining. All recommendations are **advisory only**.

## 3. Components

### 3.1 Notebooks (Fabric, attached to LH_Olist_Commerce)

| Notebook | Purpose | Output tables |
|---|---|---|
| NB_Olist_ML_Data_Drift_Monitoring | PSI drift: earliest 80% of feature rows (reference) vs latest 20% (comparison), 27 features | ml_data_drift_monitoring, ml_monitoring_run_log |
| NB_Olist_ML_Performance_Monitoring | Monthly performance + health from scored orders vs actual outcomes | ml_performance_monitoring, ml_model_health_monitoring, ml_monitoring_run_log |
| NB_Olist_ML_Model_Governance | Model identity, artifact check, review thresholds, advisory recommendation | ml_model_governance, ml_retraining_recommendations, ml_monitoring_run_log |
| NB_Olist_ML_Production_Validation | 23 checks over all 7 output tables | ml_phase9_validation_results, ml_monitoring_run_log |

Execution order: Drift → Performance → Governance → Validation. Each notebook creates its own `monitoring_run_id`; runs are ordered across notebooks by `monitored_at` / `recorded_at`, never by table order.

### 3.2 Output tables (7)

| Table | Grain | Rows (latest run) |
|---|---|---|
| ml_data_drift_monitoring | one row per feature per run | 27 |
| ml_performance_monitoring | one row per calendar month per run | 23 |
| ml_model_health_monitoring | one row per calendar month per run | 23 |
| ml_retraining_recommendations | one row per governance run | 1 |
| ml_model_governance | one row per governance run | 1 |
| ml_monitoring_run_log | one row per notebook execution | 8 (4 interactive + 4 pipeline) |
| ml_phase9_validation_results | one row per check per validation run | 23 |

Full schemas: `docs/data_dictionary/phase_9_monitoring_dictionary.md`. Tables are **append-mode**: every run adds rows. All downstream logic (DAX, report) selects the latest run by timestamp, never by row position.

### 3.3 Pipeline

`PL_Olist_ML_Monitoring` — 4 Notebook activities in order (Drift → Performance → Governance → Validation), connected by On success arrows, no recurring schedule (historical snapshot by design).

Run 2026-12-10 15:25–15:30 PKT: **all 4 activities Succeeded** — Drift 1m 13s, Performance 1m 5s, Governance 1m 7s, Validation 1m 21s.

### 3.4 Power BI

Semantic model `SM_Olist_Intelligent_Analytics`, report `RPT_Olist_Intelligent_Analytics`, new page **`04 ML and AI`** (extension page; the assignment specifies a 3-page report, so Pages 1–3 are unchanged).

- 6 monitoring tables added (Direct Lake, **disconnected — no relationships**). `ml_phase9_validation_results` was not added as a visual source; it is evidence, not a visual.
- 21 new DAX measures in `_Measures` (total measures now 74: 43 Phase 6 + 10 Phase 8 + 21 Phase 9). Every latest-run measure recomputes its own `VAR _latest = MAX(table[timestamp])` and filters on it; no measure is referenced inside another measure's CALCULATE filter (that caused the Phase 8 PLACEHOLDER error).
- Page 4 visuals: disclaimer text box, 6 top-row cards, PSI bar chart, drift donut (latest-run filter), monthly performance line chart, health table (latest-run filter), execution table (no filter — all runs shown).

## 4. Design decisions (locked)

1. **Drift split:** `analytics_ml_features` sorted by `order_purchase_timestamp`; earliest 80% = reference (77,176 rows, 2016-09-15 to 2018-05-26), latest 20% = comparison (19,294 rows, 2018-05-26 to 2018-08-29). PSI for all 27 features. Numeric bins are built from the reference population and applied unchanged to the comparison. Missing values are a separate category.
2. **PSI thresholds (heuristics, not proof):** < 0.10 LOW, 0.10–0.20 MODERATE, > 0.20 SIGNIFICANT. PSI measures distribution change, not model degradation — drift status and measured performance are always reported separately.
3. **Performance periods:** calendar months from `purchase_timestamp` in `ml_late_delivery_scores` (23 periods, Sep 2016–Aug 2018). Actual outcome comes from `analytics_ml_features.late_delivery_flag` joined on `order_id`. A month with only one actual class gets null ROC-AUC/PR-AUC, not a misleading value. PR-AUC here is average precision over ranked predictions.
4. **Health (missing/invalid handled, not dropped):** all rows counted for `scored_orders`; null/non-finite probabilities counted as missing; probabilities outside [0,1] counted as invalid; metrics computed only on rows with valid binary actual and valid probability; high-risk rate from full-period `risk_category` values.
5. **Governance review triggers (advisory only, never automatic retraining):**
   - Any SIGNIFICANT PSI → model/data review.
   - Monthly PR-AUC below 80% of Phase 8 test PR-AUC (0.8 × 0.0985 = 0.0788) → review.
   - Monthly F1 below 80% of Phase 8 tuned test F1 (0.8 × 0.1839 = 0.14712) → review.
   - 2+ months below either threshold → stronger retraining consideration.
   - Any missing/invalid probability → data-quality review.
6. **Model identity (verified values):** registered model `Olist_Late_Delivery_Best`, version `3`, type Logistic Regression, threshold 0.5629, training `ml_run_id` 7e6cf7c5-6827-4649-9e3d-b0c41574d586, 27 features (24 numeric + 3 categorical), train 67,529 / validation 9,647 / test 19,294. Artifact `/lakehouse/default/Files/phase_8_models/best_late_delivery_model.joblib` + metadata JSON — existence checked from files; the notebook does **not** independently query the MLflow registry to confirm version 3 is still present (documented limitation).
7. **Latest run selection:** always by timestamp (`monitored_at` / `recorded_at` descending), never `iloc[-1]` on unordered table reads.

## 5. Verified results (2026-12-10, latest interactive runs)

- Drift: 27 features — **5 SIGNIFICANT, 1 MODERATE, 21 LOW**. Top PSI: purchase_month 6.893, estimated_days 0.383, order_freight_value 0.255, items_total_freight 0.255, freight_per_item 0.216; MODERATE: dominant_category 0.169.
- Performance: 23 monthly periods, 96,470 scored orders, 21,077 high-risk (21.8%), 0 missing / 0 invalid probabilities.
- Governance: **REVIEW_REQUIRED**, recommendation **RETRAINING_CONSIDERATION** — 5 features with SIGNIFICANT drift and 13/23 months below performance thresholds (PR-AUC below in 8 months, F1 below in 13). Advisory only.
- Validation: **23/23 checks PASS**.
- Pipeline: SUCCEEDED 2026-12-10 15:25–15:30 PKT.

Full numbers, interpretation, and the honest reading of the purchase_month PSI artifact: `docs/technical_appendix/phase_9_mlops_monitoring_report.md`.

## 6. Known issues and corrections during the build

- NB1 verification cell first failed with a Spark `MISSING_ATTRIBUTES` error: the cell called `spark.table()` twice and mixed a column from the second DataFrame into a filter on the first. Fixed by loading the table once; full notebook re-run passed.
- The first NB1 run (3f7e9bc2) was cleaned up with DELETEs after the re-run duplicated its 27 rows; cleanup confirmed (drift 27 rows, run log 1 row) before Sessions 2–4 ran.
- ChatGPT's rebuilt Phase 9 plan had correct names/columns but still mangled imports and truncated cells; Muse's rebuilt notebooks (syntax-checked with `py_compile`) were used for execution.

## 7. Evidence

`reports/evidence/phase_9/` — pipeline design + run screenshots, full saved Page 4, cards/PSI close-up, fixed donut, line chart, README mapping (ZIP: `olist-phase-9-evidence.zip`).

## 8. What Phase 9 does not do

- No live endpoint, no real-time monitoring, no automatic retraining.
- No claim that drift proves the model degraded (PSI is a heuristic; performance is measured separately).
- No DL/MLP model (removed from the Phase 9 plan on 2026-12-07; placement undecided — see Phase 12 deck).
- No GenAI/RAG (Phase 10).
