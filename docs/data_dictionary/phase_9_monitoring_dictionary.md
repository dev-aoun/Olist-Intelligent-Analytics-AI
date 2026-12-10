# Phase 9 — Monitoring Data Dictionary

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Phase:** 9 — MLOps Productionization, Model Monitoring & Governance
**Date:** 2026-12-10
**Lakehouse:** LH_Olist_Commerce (Fabric workspace Olist-Intelligent-Analytics-AI)

All 7 tables are append-mode: every notebook or pipeline run adds rows. Downstream logic selects the latest run by timestamp (`monitored_at` / `recorded_at` / `recommended_at` descending), never by row position. All timestamps are recorded in UTC.

Source tables (Phase 8): `analytics_ml_features` (96,470 delivered orders, 27 features, `late_delivery_flag` Integer 0/1), `ml_late_delivery_scores` (96,470 rows, `late_delivery_probability`, `risk_category` HIGH_RISK / BELOW_THRESHOLD, `purchase_timestamp`), `ml_model_results`, `ml_feature_importance`.

## 1. ml_data_drift_monitoring

One row per feature per drift run. Latest interactive run 9ceff3f1 (2026-12-10 10:04:23 UTC): 27 rows.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the drift notebook run |
| monitored_at | TIMESTAMP | UTC time the run was recorded |
| feature | STRING | Feature name from analytics_ml_features (27 features) |
| feature_type | STRING | numeric or categorical |
| psi | DOUBLE | Population Stability Index, reference (earliest 80%) vs comparison (latest 20%). PSI < 0.10 LOW, 0.10–0.20 MODERATE, > 0.20 SIGNIFICANT |
| drift_status | STRING | LOW, MODERATE, SIGNIFICANT, or NOT_CALCULABLE (no NOT_CALCULABLE rows in the latest run; all 27 PSI values calculable) |
| reference_rows | INT | Rows in the reference split (77,176) |
| comparison_rows | INT | Rows in the comparison split (19,294) |
| reference_missing_pct | DOUBLE | % missing in reference split (feature-level) |
| comparison_missing_pct | DOUBLE | % missing in comparison split (feature-level) |

Check values (latest run): 5 SIGNIFICANT (purchase_month 6.893, estimated_days 0.383, order_freight_value 0.255, items_total_freight 0.255, freight_per_item 0.216), 1 MODERATE (dominant_category 0.169), 21 LOW.

## 2. ml_performance_monitoring

One row per calendar month per performance run. Latest interactive run 49863698 (2026-12-10 10:13:18 UTC): 23 rows.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the performance notebook run |
| monitored_at | TIMESTAMP | UTC time the run was recorded |
| monitoring_period | STRING | Calendar month, yyyy-MM, from purchase_timestamp (23 periods, Sep 2016–Aug 2018) |
| model_name | STRING | Logistic Regression |
| ml_run_id | STRING | Phase 8 training run id (7e6cf7c5-6827-4649-9e3d-b0c41574d586) |
| threshold_used | DOUBLE | 0.5629095810102189 (validation-tuned threshold from Phase 8) |
| scored_orders | INT | Scored orders in the month |
| precision | DOUBLE | Precision at the tuned threshold (valid rows only) |
| recall | DOUBLE | Recall at the tuned threshold (valid rows only) |
| f1 | DOUBLE | F1 at the tuned threshold (valid rows only) |
| accuracy | DOUBLE | Accuracy at the tuned threshold (valid rows only) |
| roc_auc | DOUBLE | ROC-AUC for the month; null when the month has only one actual class |
| pr_auc | DOUBLE | PR-AUC (average precision) for the month; null when the month has only one actual class |

Check values (latest run): 23 months, 96,470 scored orders total. Review thresholds: PR-AUC 0.0788, F1 0.14712 (80% of Phase 8 test values). 13/23 months below at least one threshold (PR-AUC below in 8, F1 below in 13).

## 3. ml_model_health_monitoring

One row per calendar month per performance run. Latest interactive run 49863698: 23 rows.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the performance notebook run |
| monitored_at | TIMESTAMP | UTC time the run was recorded |
| monitoring_period | STRING | Calendar month, yyyy-MM (23 periods) |
| model_name | STRING | Logistic Regression |
| ml_run_id | STRING | Phase 8 training run id |
| scored_orders | INT | All scored rows in the month (missing/invalid included) |
| high_risk_orders | INT | Rows with risk_category = HIGH_RISK in the month |
| high_risk_rate_pct | DOUBLE | high_risk_orders / scored_orders × 100 for the month |
| actual_late_rate_pct | DOUBLE | Actual late rate (late_delivery_flag = 1) for the month, % |
| mean_probability | DOUBLE | Mean late_delivery_probability in the month |
| median_probability | DOUBLE | Median late_delivery_probability in the month |
| min_probability | DOUBLE | Minimum late_delivery_probability in the month |
| max_probability | DOUBLE | Maximum late_delivery_probability in the month |
| missing_probability_count | INT | Null / non-finite probabilities in the month |
| missing_actual_count | INT | Missing actual outcomes in the month |
| invalid_probability_count | INT | Probabilities outside [0, 1] in the month |

Check values (latest run): 96,470 scored orders, 21,077 high-risk (21.8%), 0 missing probabilities, 0 missing actuals, 0 invalid probabilities. Average of mean_probability across months: 0.46 (Power BI Page 4).

## 4. ml_retraining_recommendations

One row per governance run. Latest run 095d9992 (2026-12-10 10:16:35 UTC): 1 row.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the governance notebook run |
| recommended_at | TIMESTAMP | UTC time the recommendation was recorded |
| model_name | STRING | Olist_Late_Delivery_Best |
| model_version | STRING | 3 |
| recommendation_status | STRING | RETRAINING_CONSIDERATION (latest run). Advisory only — never triggers automatic retraining |
| significant_drift_features | INT | Count of SIGNIFICANT drift features in the latest drift run (5) |
| low_performance_periods | INT | Months below at least one performance review threshold (13) |
| missing_probability_count | INT | Missing probabilities in the latest health run (0) |
| missing_actual_count | INT | Missing actuals in the latest health run (0) |
| invalid_probability_count | INT | Invalid probabilities in the latest health run (0) |
| pr_auc_review_threshold | DOUBLE | 0.0788 (80% of Phase 8 test PR-AUC 0.0985) |
| f1_review_threshold | DOUBLE | 0.14712 (80% of Phase 8 tuned test F1 0.1839) |
| automatic_retraining | BOOLEAN | Always False — retraining is a human decision |
| recommendation_reason | STRING | Human-readable reason: 5 features show SIGNIFICANT drift; 13 months below performance review thresholds; consider retraining |

## 5. ml_model_governance

One row per governance run. Latest run 095d9992: 1 row.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the governance notebook run |
| recorded_at | TIMESTAMP | UTC time the record was written |
| model_name | STRING | Olist_Late_Delivery_Best |
| model_version | STRING | 3 |
| model_type | STRING | Logistic Regression |
| model_threshold | DOUBLE | 0.5629095810102189 |
| training_ml_run_id | STRING | 7e6cf7c5-6827-4649-9e3d-b0c41574d586 |
| feature_version | STRING | Feature set version from Phase 8 metadata |
| feature_count | INT | 27 |
| numeric_feature_count | INT | 24 |
| categorical_feature_count | INT | 3 |
| train_rows | INT | 67,529 |
| validation_rows | INT | 9,647 |
| test_rows | INT | 19,294 |
| artifact_path | STRING | /lakehouse/default/Files/phase_8_models/best_late_delivery_model.joblib |
| metadata_path | STRING | /lakehouse/default/Files/phase_8_models/best_late_delivery_model_metadata.json |
| artifact_exists | BOOLEAN | True (file existence checked; MLflow registry not independently queried) |
| metadata_exists | BOOLEAN | True |
| monitoring_type | STRING | Retrospective temporal stability analysis (historical data, not live) |
| governance_status | STRING | REVIEW_REQUIRED (latest run) |

## 6. ml_monitoring_run_log

One row per notebook execution (interactive + pipeline). 8 rows after the pipeline run (4 interactive + 4 pipeline; the first NB1 run 3f7e9bc2 was deleted in cleanup).

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the notebook run |
| notebook_name | STRING | NB_Olist_ML_Data_Drift_Monitoring, NB_Olist_ML_Performance_Monitoring, NB_Olist_ML_Model_Governance, or NB_Olist_ML_Production_Validation |
| started_at | TIMESTAMP | UTC start time |
| completed_at | TIMESTAMP | UTC completion time |
| status | STRING | SUCCESS (all 8 rows) |
| rows_written | INT | Rows written to the notebook's output table(s) |
| details | STRING | Free-text run notes |

## 7. ml_phase9_validation_results

One row per validation check per validation run. Latest run 809b3c0f (2026-12-10 10:19:16 UTC): 23 rows, 23/23 PASS.

| Column | Type | Description |
|---|---|---|
| monitoring_run_id | STRING | UUID of the validation notebook run |
| checked_at | TIMESTAMP | UTC time the checks ran |
| check_name | STRING | Name of the check (table existence, row counts, metric ranges, feature coverage, governance, no auto-retraining, run-log completeness, etc.) |
| status | STRING | PASS / FAIL (23/23 PASS in the latest run) |
| observed_value | STRING | Observed value as text |
| expected_value | STRING | Expected value as text |
| details | STRING | Free-text detail |

## 8. Power BI measures (Phase 9, 21 new — total 74)

Semantic model SM_Olist_Intelligent_Analytics, `_Measures` table. Monitoring tables are disconnected (no relationships); every latest-run measure recomputes `VAR _latest = MAX(table[timestamp])`. Full formulas: `olist-phase-9/phase_9_dax_measures.md`.

| Measure | Table / timestamp | Format | Check value |
|---|---|---|---|
| Latest Drift Timestamp | ml_data_drift_monitoring[monitored_at] | Date/Time | latest run |
| Latest Average PSI | ml_data_drift_monitoring[psi] | Decimal, 4dp | — |
| Latest Significant Drift Features | drift_status = SIGNIFICANT | Whole number | 5 |
| Latest Moderate Drift Features | drift_status = MODERATE | Whole number | 1 |
| Latest Drift Feature Count | ml_data_drift_monitoring | Whole number | 27 |
| Average Monitoring PR-AUC | ml_performance_monitoring[pr_auc] | Decimal, 4dp | — |
| Average Monitoring ROC-AUC | ml_performance_monitoring[roc_auc] | Decimal, 4dp | — |
| Average Monitoring F1 | ml_performance_monitoring[f1] | Decimal, 4dp | — |
| Average Monitoring Recall | ml_performance_monitoring[recall] | Decimal, 4dp | — |
| Total Monitored Orders | ml_performance_monitoring[scored_orders] | Whole number | 96,470 |
| Monitoring Period Count | ml_performance_monitoring | Whole number | 23 |
| Total High Risk Orders | ml_model_health_monitoring[high_risk_orders] | Whole number | 21,077 |
| Average High Risk Rate | ml_model_health_monitoring[high_risk_rate_pct] | Percentage, 2dp | ~21.85% |
| Average Actual Late Rate | ml_model_health_monitoring[actual_late_rate_pct] | Percentage, 2dp | ~8% |
| Missing Prediction Probabilities | ml_model_health_monitoring[missing_probability_count] | Whole number | 0 |
| Invalid Prediction Probabilities | ml_model_health_monitoring[invalid_probability_count] | Whole number | 0 |
| Latest Model Version | ml_model_governance[model_version] | General | 3 |
| Latest Model Threshold | ml_model_governance[model_threshold] | Decimal, 4dp | 0.5629 |
| Latest Recommendation | ml_retraining_recommendations[recommendation_status] | General | RETRAINING_CONSIDERATION |
| Automatic Retraining Enabled Count | automatic_retraining = TRUE() | Whole number | 0 |
| Monitoring Execution Count | ml_monitoring_run_log | Whole number | 8 |

Note: `Average Monitoring PR-AUC` and `Average Monitoring ROC-AUC` contain hyphens, so in the formula bar they must be written bracketed: `[Average Monitoring PR-AUC] = ...`.
