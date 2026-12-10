# Phase 9 — MLOps Monitoring Report (Technical Appendix)

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Phase:** 9 — MLOps Productionization, Model Monitoring & Governance
**Date:** 2026-12-10
**Status:** All notebooks, pipeline, and Power BI Page 4 complete and verified.
**Official specialization:** Data Engineering, Track 1. ML/MLOps are extensions.

## 1. What was built

A monitoring system for the Phase 8 late-delivery model (Logistic Regression, registered `Olist_Late_Delivery_Best` v3, threshold 0.5629): drift detection (PSI), monthly performance monitoring, health monitoring, governance with advisory retraining recommendations, and an independent validation notebook — all orchestrated by pipeline `PL_Olist_ML_Monitoring` and visualised on Power BI page `04 ML and AI`.

This is a **retrospective temporal stability analysis** on historical 2016–2018 data. It is not live production monitoring, not a live prediction service, and it never retrains automatically.

## 2. Execution log

| Session | Notebook / activity | Run id | Time (UTC) | Result |
|---|---|---|---|---|
| 1 | NB_Olist_ML_Data_Drift_Monitoring (1st run) | 3f7e9bc2-00ae-4772-9b53-545ce25eeb8f | 2026-12-10 10:02:24 | 27 drift rows saved; verification cell failed (double `spark.table()` bug, fixed) |
| 1 | NB_Olist_ML_Data_Drift_Monitoring (re-run) | 9ceff3f1-a0d4-4947-a056-c620e4de9053 | 2026-12-10 10:04:23 | PASS — 27 rows. Old run cleaned up with DELETEs; drift table 27 rows, run log 1 row |
| 2 | NB_Olist_ML_Performance_Monitoring | 49863698-6d54-4b2a-a4f3-8d4e1353af6d | 2026-12-10 10:13:18 | PASS — 23 performance + 23 health rows |
| 3 | NB_Olist_ML_Model_Governance | 095d9992-d66b-4091-a890-79441e35a834 | 2026-12-10 10:16:35 | PASS — governance REVIEW_REQUIRED, recommendation RETRAINING_CONSIDERATION |
| 4 | NB_Olist_ML_Production_Validation | 809b3c0f-ea70-4f9b-828f-cb6dcc50d789 | 2026-12-10 10:19:16 | PASS — 23/23 checks |
| 5 | PL_Olist_ML_Monitoring (pipeline) | — | 2026-12-10 15:25–15:30 PKT | SUCCEEDED — Drift 1m 13s, Performance 1m 5s, Governance 1m 7s, Validation 1m 21s |
| 6 | Power BI Page 4 `04 ML and AI` | — | 2026-12-10 | 6 tables added (disconnected), 21 measures, all visuals built, report saved and screenshot-verified |

Note: notebook printed timestamps are UTC (`datetime.now(timezone.utc)`); chat/pipeline times are PKT (UTC+5).

## 3. Drift results (Session 1, latest run 9ceff3f1)

- Reference: earliest 80% of feature rows — 77,176 rows, 2016-09-15 to 2018-05-26.
- Comparison: latest 20% — 19,294 rows, 2018-05-26 to 2018-08-29.
- 27 features, all PSI values calculable: **5 SIGNIFICANT, 1 MODERATE, 21 LOW**.

| Feature | PSI | Status |
|---|---|---|
| purchase_month | 6.893 | SIGNIFICANT |
| estimated_days | 0.383 | SIGNIFICANT |
| order_freight_value | 0.255 | SIGNIFICANT |
| items_total_freight | 0.255 | SIGNIFICANT |
| freight_per_item | 0.216 | SIGNIFICANT |
| dominant_category | 0.169 | MODERATE |

### Honest reading

- **`purchase_month` PSI 6.89 is not a data problem.** It is an artifact of the temporal 80/20 split: the reference and comparison windows cover different months by construction, so the month distribution must differ. Do not present it as real drift.
- The other 4 SIGNIFICANT features are genuine distribution shifts: estimated delivery days and freight values changed in the latest months.
- `order_freight_value` and `items_total_freight` have identical PSI because they are nearly the same quantity (total freight per order).
- PSI is a heuristic. It flags distribution change; it does not prove the model got worse. Performance is measured separately (Section 4).

## 4. Performance results (Session 2, run 49863698)

- 23 monthly periods (Sep 2016–Aug 2018), 96,470 scored orders, 21,077 high-risk (21.8%).
- 0 missing probabilities, 0 missing actuals, 0 invalid probabilities.
- Model: Logistic Regression; threshold 0.5629095810102189; training ml_run_id 7e6cf7c5-6827-4649-9e3d-b0c41574d586.
- Review thresholds (80% of Phase 8 test values): PR-AUC 0.0788, F1 0.14712.
- **13 of 23 months below at least one review threshold** — PR-AUC below threshold in 8 months, F1 below in 13 months.

Interpretation: monthly performance is unstable and often below the review line. That is consistent with Phase 8's honest finding — the model is weak (test PR-AUC 0.0985 vs 5.29% base rate) because late delivery is mostly decided after purchase by carrier/logistics, which the model cannot see. The monitoring system correctly surfaces this instead of hiding it.

## 5. Governance (Session 3, run 095d9992)

- Model: `Olist_Late_Delivery_Best` v3, Logistic Regression, threshold 0.5629, 27 features (24 numeric + 3 categorical), train 67,529 / validation 9,647 / test 19,294.
- Artifact and metadata files exist (checked from lakehouse Files; MLflow registry not independently queried).
- **Governance status: REVIEW_REQUIRED.**
- **Recommendation: RETRAINING_CONSIDERATION** — reason: 5 features show SIGNIFICANT drift; 13 months below performance review thresholds; consider retraining.
- `automatic_retraining = False`. Retraining is a human decision, not an automated action.

## 6. Validation (Session 4, run 809b3c0f)

**23/23 checks PASS.** Coverage: all 6 upstream tables exist; drift latest run 27 rows / 27 unique features / valid statuses (LOW, MODERATE, SIGNIFICANT only) / all PSI non-negative; performance latest run 23 rows / scored total 96,470 / metric ranges OK; health latest run 23 rows / high-risk total 21,077 / rate ranges OK; governance single record, version 3, artifact and metadata True; recommendation single record, automatic_retraining False; run-log SUCCESS entries present for NB1, NB2, NB3.

## 7. Pipeline (Session 5)

`PL_Olist_ML_Monitoring`: Drift → Performance → Governance → Validation, On success arrows, no schedule. Run 2026-12-10 15:25–15:30 PKT — **all 4 activities Succeeded** (Drift 1m 13s, Performance 1m 5s, Governance 1m 7s, Validation 1m 21s).

Because monitoring tables are append-mode, the pipeline run appended a second set of rows (drift +27, performance +23, health +23, governance +1, recommendation +1, validation +23, run log +4). Numerical results are the same as the interactive runs (same notebooks, same data). All Power BI logic selects the latest run by timestamp, so the duplication does not distort any visual.

## 8. Power BI Page 4 (Session 6)

Page `04 ML and AI` (extension page; assignment specifies 3 pages, Pages 1–3 unchanged). 6 monitoring tables added, disconnected (no relationships). 21 DAX measures in `_Measures`; total measures 74 (43 Phase 6 + 10 Phase 8 + 21 Phase 9).

Verified card values: Latest Drift Feature Count 27, Latest Significant Drift Features 5, Latest Model Threshold 0.5629, Latest Model Version 3, Latest Recommendation RETRAINING_CONSIDERATION, Total Monitored Orders 96,470. Donut (latest-run filter): LOW 21, MODERATE 1, SIGNIFICANT 5. Health table: average mean_probability 0.46; totals 96,470 / 21,077. Line chart: Average pr_auc, roc_auc, f1, recall by monitoring_period (23 months). Execution table: all 8 runs (4 interactive + 4 pipeline).

Two fixes made during the build: the donut first showed doubled counts (54) because the latest-run filter was missing — fixed by filtering `monitored_at` to the latest timestamp; the health table first summed `mean_probability` (total 10.58) — fixed to Average (0.46).

## 9. What not to claim (viva)

- Do not claim live production monitoring, a live endpoint, or real-time drift detection.
- Do not claim purchase_month drift is a data problem — it is a split artifact.
- Do not claim drift proves model degradation — PSI is a heuristic; performance is measured separately and is the evidence that matters.
- Do not claim automatic retraining exists — the recommendation is advisory only.
- Do not claim the model is strong — PR-AUC 0.0985 is weak; the value of Phase 9 is that the monitoring catches this honestly.

## 10. Evidence

`reports/evidence/phase_9/` — pipeline design + run screenshots, full saved Page 4, cards/PSI close-up, fixed donut, line chart, README mapping (ZIP: `olist-phase-9-evidence.zip`). Notebook files: `olist-phase-9/NB_Olist_ML_Data_Drift_Monitoring.py`, `NB_Olist_ML_Performance_Monitoring.py`, `NB_Olist_ML_Model_Governance.py`, `NB_Olist_ML_Production_Validation.py` (syntax-checked).
