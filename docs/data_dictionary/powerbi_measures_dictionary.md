# Power BI Measures Dictionary — SM_Olist_Intelligent_Analytics

All 81 measures live in the `_Measures` table (43 from Phase 6 + 10 from Phase 8 ML, added 2026-12-07 + 21 from Phase 9 monitoring, added 2026-12-10 + 7 from Phase 10 RAG, added 2026-12-10). Money is in BRL (R$). Check values are from the Gold audit on 2026-12-05.

## Order and sales KPIs

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Total Orders | COUNTROWS(fact_orders) | Whole number | 99,441 |
| Total Sales | SUM(fact_orders[order_item_value]) — item prices only, no freight | Currency R$, 2dp | 13,591,643.70 BRL |
| Total Freight | SUM(fact_orders[order_freight_value]) | Currency R$, 2dp | 2,251,909.54 BRL |
| Total Payment Value | SUM(fact_orders[order_payment_value]) | Currency R$, 2dp | 16,008,872.12 BRL |
| Items Sold | COUNTROWS(fact_order_items) — one row = one item; no quantity column exists | Whole number | 112,650 |
| Average Order Value | DIVIDE([Total Sales], [Total Orders], 0) | Currency R$, 2dp | 136.68 BRL |
| Total Customers | DISTINCTCOUNT(fact_orders[customer_key]) | Whole number | — |
| Total Sellers | DISTINCTCOUNT(fact_order_items[seller_key]) | Whole number | — |
| Total Products | DISTINCTCOUNT(fact_order_items[product_key]) | Whole number | — |
| Item Sales | SUM(fact_order_items[price]) — for product/seller analysis; equals Total Sales | Currency R$, 2dp | 13,591,643.70 BRL |

## Order status KPIs

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Delivered Orders | [Total Orders] where order_status = "delivered" | Whole number | 96,478 |
| Canceled Orders | [Total Orders] where order_status = "canceled" | Whole number | 625 |
| Unavailable Orders | [Total Orders] where order_status = "unavailable" | Whole number | 609 |
| Canceled Order Rate | DIVIDE([Canceled Orders], [Total Orders], 0) | Percentage, 2dp | — |

## Delivery performance KPIs

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Late Delivered Orders | [Total Orders] where delivered and late_delivery_flag = 1 | Whole number | 7,826 |
| On-Time Delivered Orders | [Total Orders] where delivered and late_delivery_flag = 0 | Whole number | 88,652 |
| Late Delivery Rate | DIVIDE([Late Delivered Orders], [Delivered Orders], 0) | Percentage, 2dp | 8.11% |
| On-Time Delivery Rate | DIVIDE([On-Time Delivered Orders], [Delivered Orders], 0) | Percentage, 2dp | 91.89% |
| Average Delivery Days | AVERAGE(fact_orders[delivery_days]) for delivered orders | Decimal, 2dp | 12.56 |
| Average Delivery Delay Days | AVERAGE(fact_orders[delay_days]) for delivered orders; negative = early, positive = late | Decimal, 2dp | -11.88 |

## Customer review KPIs

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Total Review Records | COUNTROWS(fact_order_reviews) — no review_count column exists | Whole number | 99,224 |
| Average Review Score | AVERAGE(fact_order_reviews[review_score]) | Decimal, 2dp | 4.09 |
| Five Star Reviews | [Total Review Records] where review_score = 5 | Whole number | — |
| Low Score Reviews | [Total Review Records] where review_score <= 2 | Whole number | — |
| Low Review Rate | DIVIDE([Low Score Reviews], [Total Review Records], 0) | Percentage, 2dp | ~14% |
| Reviews with Comments | [Total Review Records] where review_comment_message is not blank | Whole number | — |
| Review Comment Rate | DIVIDE([Reviews with Comments], [Total Review Records], 0) | Percentage, 2dp | — |

## Payment KPIs

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Payment Transactions | COUNTROWS(fact_order_payments) | Whole number | 103,886 |
| Average Payment Value | AVERAGE(fact_order_payments[payment_value]) | Currency R$, 2dp | — |

## Time intelligence KPIs

Uses the active purchase-date relationship. dim_date is marked as the date table.

| Measure | Definition | Format |
|---|---|---|
| Sales Previous Year | [Total Sales] in the same period last year (SAMEPERIODLASTYEAR) | Currency R$, 2dp |
| Sales YoY Change | [Total Sales] - [Sales Previous Year] | Currency R$, 2dp |
| Sales YoY Growth % | DIVIDE([Sales YoY Change], [Sales Previous Year], 0) | Percentage, 2dp |
| Orders Previous Year | [Total Orders] in the same period last year | Whole number |
| Orders YoY Growth % | DIVIDE([Total Orders] - [Orders Previous Year], [Orders Previous Year], 0) | Percentage, 2dp |

## Alternate date analysis (inactive relationships)

| Measure | Definition | Format |
|---|---|---|
| Orders by Delivery Date | [Total Orders] with USERELATIONSHIP to delivery_date_key | Whole number |
| Orders by Approval Date | [Total Orders] with USERELATIONSHIP to approval_date_key | Whole number |
| Reviews by Answer Date | [Total Review Records] with USERELATIONSHIP to review_answer_date_key | Whole number |

## Reconciliation measures (must return 0 with no slicer)

| Measure | Definition | Format |
|---|---|---|
| Orders Fact Row Count | COUNTROWS(fact_orders) | Whole number |
| Order Items Fact Row Count | COUNTROWS(fact_order_items) | Whole number |
| Payments Fact Row Count | COUNTROWS(fact_order_payments) | Whole number |
| Reviews Fact Row Count | COUNTROWS(fact_order_reviews) | Whole number |
| Sales Reconciliation | [Total Sales] - SUM(fact_orders[order_item_value]) | Currency R$, 2dp |
| Payment Reconciliation | [Total Payment Value] - SUM(fact_orders[order_payment_value]) | Currency R$, 2dp |

If either reconciliation measure is not 0, a relationship or a filter is wrong. Fix the model, never adjust the data.

## Phase 8 ML measures (added 2026-12-07)

New tables in the model: `ml_model_results`, `ml_late_delivery_scores`, `ml_predictions`, `ml_feature_importance` (Direct Lake, from LH_Olist_Commerce). New relationships (both Active, single direction, fact_orders is the 1-side): `ml_late_delivery_scores[order_id]` → `fact_orders[order_id]`, `ml_predictions[order_id]` → `fact_orders[order_id]`. `ml_model_results` and `ml_feature_importance` have no relationships. New calculated column: `Prob Bin = INT(ml_late_delivery_scores[late_delivery_probability] * 10) / 10` (Decimal, 1dp) — used for the Page 2 probability histogram.

### Batch scoring KPIs (Page 2)

| Measure | Definition | Format | Check value |
|---|---|---|---|
| ML Scored Orders | COUNTROWS(ml_late_delivery_scores) | Whole number | 96,470 |
| High-Risk Orders | COUNTROWS where risk_category = "HIGH_RISK" | Whole number | 21,077 |
| High-Risk Share | DIVIDE([High-Risk Orders], [ML Scored Orders]) | Percentage, 2dp | 21.85% |

### Best model KPIs (Page 3)

Best model = highest test PR-AUC among non-Dummy models (Logistic Regression). Each measure recomputes the best model in VARs — a measure must NOT be referenced inside another measure's CALCULATE filter (error: "A function 'PLACEHOLDER' has been used in a True/False expression..."). Dummy models are excluded with `model_name <> "Dummy (most_frequent)" && model_name <> "Dummy (stratified)"`.

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Best Model Name | Model with max test PR-AUC among non-Dummy models | Text | Logistic Regression |
| Best Model PR-AUC | Test PR-AUC of the best model | Decimal, 4dp | 0.0985 |
| Best Model ROC-AUC | Test ROC-AUC of the best model | Decimal, 4dp | 0.7298 |
| Best Model F1 | Test F1 at the validation-tuned threshold | Decimal, 4dp | 0.1839 |
| Best Model Precision | Test precision at the tuned threshold | Decimal, 4dp | 0.1063 |
| Best Model Recall | Test recall at the tuned threshold | Decimal, 4dp | 0.6797 |
| Best Model Accuracy | Test accuracy at the tuned threshold | Decimal, 4dp | 0.6807 |

Page 2 ML visuals: 3 cards (ML Scored Orders, High-Risk Orders, High-Risk Share), High-Risk Orders by customer_region bar, Prob Bin histogram, high-risk orders table (risk_category = HIGH_RISK, sorted by late_delivery_probability desc). Page 3 ML visuals: 5 cards (Best Model Name, PR-AUC, F1, Precision, Recall), Top 15 SHAP bar (ml_feature_importance, importance_method = SHAP, Top 15 by mean_abs_shap), test predictions table (ml_predictions, sorted by predicted_probability desc). A 4th page `04 ML and AI` was added 2026-12-10 for Phase 9 monitoring (see Phase 9 section below); Pages 1–3 are the core 3-page report and are unchanged.

## Phase 9 monitoring measures (added 2026-12-10)

New tables in the model: `ml_data_drift_monitoring`, `ml_performance_monitoring`, `ml_model_health_monitoring`, `ml_retraining_recommendations`, `ml_model_governance`, `ml_monitoring_run_log` (Direct Lake, from LH_Olist_Commerce). **No relationships** — the tables are disconnected (different grains; a relationship would multiply counts). `ml_phase9_validation_results` was not added as a visual source. Every latest-run measure recomputes its own `VAR _latest = MAX(table[timestamp])` and filters on it — never reference one measure inside another measure's CALCULATE filter (Phase 8 PLACEHOLDER error). Monitoring tables are append-mode (interactive + pipeline runs), so the latest-timestamp filter is essential. Full formulas: `olist-phase-9/phase_9_dax_measures.md`.

### Drift KPIs (Page 4)

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Latest Drift Timestamp | MAX(ml_data_drift_monitoring[monitored_at]) | Date/Time | latest run |
| Latest Average PSI | Average psi in the latest drift run | Decimal, 4dp | — |
| Latest Significant Drift Features | COUNTROWS where drift_status = "SIGNIFICANT" in the latest run | Whole number | 5 |
| Latest Moderate Drift Features | COUNTROWS where drift_status = "MODERATE" in the latest run | Whole number | 1 |
| Latest Drift Feature Count | COUNTROWS in the latest drift run | Whole number | 27 |

### Performance KPIs (Page 4)

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Average Monitoring PR-AUC | Average pr_auc in the latest performance run (name bracketed in the formula bar: `[Average Monitoring PR-AUC]`) | Decimal, 4dp | — |
| Average Monitoring ROC-AUC | Average roc_auc in the latest performance run (name bracketed: `[Average Monitoring ROC-AUC]`) | Decimal, 4dp | — |
| Average Monitoring F1 | Average f1 in the latest performance run | Decimal, 4dp | — |
| Average Monitoring Recall | Average recall in the latest performance run | Decimal, 4dp | — |
| Total Monitored Orders | SUM(scored_orders) in the latest performance run | Whole number | 96,470 |
| Monitoring Period Count | COUNTROWS in the latest performance run | Whole number | 23 |

### Health KPIs (Page 4)

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Total High Risk Orders | SUM(high_risk_orders) in the latest health run | Whole number | 21,077 |
| Average High Risk Rate | Average high_risk_rate_pct in the latest health run | Percentage, 2dp | ~21.85% |
| Average Actual Late Rate | Average actual_late_rate_pct in the latest health run | Percentage, 2dp | ~8% |
| Missing Prediction Probabilities | SUM(missing_probability_count) in the latest health run | Whole number | 0 |
| Invalid Prediction Probabilities | SUM(invalid_probability_count) in the latest health run | Whole number | 0 |

### Governance KPIs (Page 4)

| Measure | Definition | Format | Check value |
|---|---|---|---|
| Latest Model Version | MAX(model_version) in the latest governance record | General | 3 |
| Latest Model Threshold | MAX(model_threshold) in the latest governance record | Decimal, 4dp | 0.5629 |
| Latest Recommendation | MAX(recommendation_status) in the latest recommendation record | General | RETRAINING_CONSIDERATION |
| Automatic Retraining Enabled Count | COUNTROWS where automatic_retraining = TRUE() in the latest run | Whole number | 0 |
| Monitoring Execution Count | COUNTROWS(ml_monitoring_run_log) — all runs, no latest filter | Whole number | 8 |

Page 4 visuals: disclaimer text box (retrospective analysis, 2016–2018 data, not live monitoring; PSI is a heuristic), 6 top-row cards (Latest Drift Feature Count, Latest Significant Drift Features, Latest Model Threshold, Latest Model Version, Latest Recommendation, Total Monitored Orders), PSI bar chart (Y-axis feature, X-axis Average of psi, Legend drift_status, sorted descending), drift donut (Legend drift_status, Values Count of feature, visual filter monitored_at = latest timestamp — without it counts double, 54 instead of 27), monthly performance line chart (X-axis monitoring_period, Y-axis Average of pr_auc, roc_auc, f1, recall), health table (monitoring_period, scored_orders, high_risk_orders, mean_probability — Average, not Sum — with latest-run filter), execution table (notebook_name, started_at, completed_at, status, rows_written, no filter, sorted by started_at descending).

## Phase 10 RAG measures (added 2026-12-10)

New tables in the model: `genai_review_chunks`, `genai_rag_qa_pairs`, `genai_rag_evaluation` (Direct Lake, from LH_Olist_Commerce). **No relationships** — disconnected (the QA key lists are JSON text, not joinable keys). `genai_review_chunks` and `genai_rag_qa_pairs` are overwrite tables (40,950 / 15 rows); `genai_rag_evaluation` is append-mode with 60 rows (4 NB4 runs × 15), so the 4 evaluation measures filter to the latest run only with their own `VAR _latest = MAX(genai_rag_evaluation[evaluated_at])` — never reference one measure inside another measure's CALCULATE filter (Phase 8 PLACEHOLDER error). Full formulas: `olist-phase-10/phase_10_powerbi_short.md`.

| Measure | Definition | Format | Check value |
|---|---|---|---|
| RAG Review Chunks | COUNTROWS(genai_review_chunks) | Whole number | 40,950 |
| RAG Reviews with Text | DISTINCTCOUNT(genai_review_chunks[review_record_key]) | Whole number | 40,950 |
| RAG QA Questions | COUNTROWS(genai_rag_qa_pairs) | Whole number | 15 |
| RAG Recall@5 | AVERAGE(recall_at_5) in the latest evaluation run | Decimal, 4dp | 0.6056 |
| RAG Recall@10 | AVERAGE(recall_at_10) in the latest evaluation run | Decimal, 4dp | 1.0000 |
| RAG MRR | AVERAGE(reciprocal_rank) in the latest evaluation run | Decimal, 4dp | 0.8689 |
| RAG Factuality | AVERAGE(factuality_rate) in the latest evaluation run | Decimal, 4dp | 1.0000 |

nDCG@10 (0.8883) has no separate measure; it appears in the evaluation table. Model totals after Phase 10: 21 tables (8 Gold + 4 ML + 6 monitoring + 3 RAG), 81 measures.

Page 4 RAG visuals (lower half, below the Phase 9 visuals): 5 cards (RAG Review Chunks, RAG QA Questions, RAG Recall@5, RAG Recall@10, RAG Factuality), chunks by review score bar (Y-axis review_score, X-axis RAG Review Chunks), chunks by late delivery bar (Y-axis late_delivery_flag, X-axis RAG Review Chunks), 15 questions + expected answers table (qa_id, question, expected_answer, sorted by qa_id), evaluation per question table (qa_id, recall_at_5, recall_at_10, reciprocal_rank, ndcg_at_10, factuality_rate, visual filter evaluated_at = latest timestamp — without it the table sums 4 runs, 60 rows, totals 36.33 / 60.00 / 52.13 / 53.30 / 60.00; with it, 15 rows, totals 9.08 / 15.00 / 13.03 / 13.33 / 15.00). The short guide's Step 4 RAG text box was not added to the page.

Two post-export fixes (2026-12-10 night, verified in the re-exported PDF 22:23 PKT): (1) Page 2 High-Risk Orders by customer_region chart was broken again (all bars ~21K + Blank) because the `ml_late_delivery_scores → fact_orders` relationship had `fact_orders` as the Many side; fixed by changing Cardinality to One to many (1:*). (2) Page 4 evaluation table showed sums of 4 runs; fixed with the latest-run filter above.

## Rules

- `late_delivery_flag` is Integer. Always use `= 1` / `= 0`. Never TRUE()/FALSE().
- Money in fact_orders is `order_item_value`, `order_freight_value`, `order_payment_value`. The names `item_value`, `freight_value`, `payment_value` do not exist in fact_orders.
- Delay is `delay_days`, not `delivery_delay_days`.
- There is no `item_quantity` column. One row in fact_order_items is one item sold. Use COUNTROWS.
- There is no `review_count` column. One row in fact_order_reviews is one review record. Use COUNTROWS.
- Currency is BRL (R$). Never label it PKR or USD.
