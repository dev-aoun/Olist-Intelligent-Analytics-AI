# Phase 8 — ML Report: Late-Delivery Prediction

## 1. Objective

Predict whether a delivered order will arrive late, using only information available at purchase time.

## 2. Implementation

Two Microsoft Fabric notebooks were created:

- `NB_Olist_ML_Modeling`
- `NB_Olist_ML_Validation`

Pipeline: `PL_Olist_ML_Modeling` (modeling first, validation second, no schedule, run once).

## 3. Target and population

Target: `late_delivery_flag` (1 = late, 0 = on-time). Training rows: delivered orders with a known flag — **96,470 orders, 7,826 late (8.11%)**. Eight delivered orders had a NULL flag and were excluded (no outcome to learn from).

## 4. Leakage control

Only purchase-time information is used as features. Delivery dates, delivery_days, delay_days, final order_status, review scores and review text are forbidden and are asserted out of the feature table in code and checked again by validation (check `no_leakage_columns` PASS).

## 5. Split and models

Time-based 70% train / 10% validation / 20% test by purchase timestamp.

- Train: **67,529 rows**, last purchase 2018-04-15 20:12:35, late rate 9.03%
- Validation: **9,647 rows**, last purchase 2018-05-26 18:16:57
- Test: **19,294 rows**, late rate 5.29% (the late rate fell in the latest months)

Models: Dummy (most_frequent), Dummy (stratified), Logistic Regression, Random Forest, XGBoost. Primary metric: PR-AUC. Threshold tuned on validation only (max F1).

## 6. Results

ML run ID: `87dcfc40-e58e-4b33-a2d8-f3bd45077ef1` (2026-12-06).

| Model | Test PR-AUC | Test ROC-AUC | F1 @ 0.5 | Precision @ 0.5 | Recall @ 0.5 | Accuracy @ 0.5 | Tuned threshold | F1 (tuned) | Precision (tuned) | Recall (tuned) |
|---|---|---|---|---|---|---|---|---|---|---|
| **Logistic Regression** | **0.0985** | **0.7298** | 0.1532 | 0.0837 | 0.9011 | 0.4729 | 0.5629 | **0.1839** | 0.1063 | 0.6797 |
| XGBoost | 0.0959 | 0.6422 | 0.1540 | 0.1231 | 0.2057 | 0.8804 | 0.3830 | 0.1548 | 0.0992 | 0.3526 |
| Random Forest | 0.0905 | 0.6833 | 0.0000 | 0.0000 | 0.0000 | 0.9469 | 0.1200 | 0.1663 | 0.1113 | 0.3291 |
| Dummy (stratified) | 0.0537 | 0.5072 | 0.0766 | 0.0610 | 0.1028 | 0.8687 | 0.0000 | 0.1005 | 0.0529 | 1.0000 |
| Dummy (most_frequent) | 0.0529 | 0.5000 | 0.0000 | 0.0000 | 0.0000 | 0.9471 | 0.0000 | 0.1005 | 0.0529 | 1.0000 |

Best model (highest test PR-AUC among real models): **Logistic Regression**. At the tuned threshold its test precision is **0.1063**, recall **0.6797**, accuracy **0.6807**.

Confusion matrix, Logistic Regression, tuned threshold 0.5629 (test set, 19,294 orders):

|  | Predicted on-time | Predicted late |
|---|---|---|
| Actual on-time | 12,440 | 5,833 |
| Actual late | 327 | 694 |

Top 5 features by mean |SHAP| (Logistic Regression, 2,000-row test sample):

1. `num__estimated_days` — 0.3894
2. `num__freight_per_item` — 0.1536
3. `cat__customer_region_Southeast` — 0.1471
4. `cat__customer_region_Northeast` — 0.0862
5. `num__distinct_sellers` — 0.0541

Batch scoring: all 96,470 delivered orders scored; **21,077 flagged HIGH_RISK (21.8%)**.

- MLflow experiment: `Olist_ML_Late_Delivery` (15 runs — 5 models × 3 runs: interactive, re-run, pipeline); best model registered as `Olist_Late_Delivery_Best` (version 3 after the pipeline run). Model artifact also saved as `Files/phase_8_models/best_late_delivery_model.joblib` with metadata JSON.
- Batch scores: 96,470 orders scored, 21,077 HIGH_RISK (21.8%).
- Validation: run `2b6e1ace-ad80-4109-be40-40640e356282`, **13/13 checks PASS**, 2026-12-06 12:35:29 UTC.

## 7. Interpretation and limitations

The model predicts from purchase-time signals only. It cannot see anything that happens after the order is placed. A high PR-AUC means the model ranks risky orders well; it does not mean every flagged order will be late. The threshold trades precision against recall: a lower threshold catches more late orders but flags more on-time orders too. The test set is from the latest months, so the reported metrics describe performance on recent orders, not a random sample.

The honest result is that PR-AUC is low (0.0985 against a 5.29% test base rate — about 1.9x the base rate). Purchase-time features alone predict late delivery only weakly: the promised window (`estimated_days`), freight per item and region carry most of the signal, and the rest is decided after purchase by carrier and logistics, which the model cannot see. Logistic Regression beat both tree models on PR-AUC, which suggests the signal in these features is mostly linear and the trees added variance, not signal. Random Forest at threshold 0.5 predicted no order as late at all (F1 0.0) — a reminder that a 0.5 threshold is meaningless on an imbalanced problem and the tuned threshold is what matters.

## 8. Conclusion

Logistic Regression is the selected model: test PR-AUC 0.0985, ROC-AUC 0.7298, F1 0.1839 at the validation-tuned threshold 0.5629 (precision 0.1063, recall 0.6797). It clearly beats both Dummy baselines (PR-AUC 0.053–0.054), so the features carry real signal — but the signal is weak. At the tuned threshold it catches 68% of late orders while flagging 21.8% of all orders as high-risk, so only about 1 in 10 flagged orders is actually late. The model is useful as a ranking and early-warning tool, not as a decision rule: flagging an order should trigger a check (confirm the carrier, warn the customer), not a conclusion that it will be late. No claim is made that the model improves delivery performance — that would need an intervention study. The pipeline, validation (13/13 PASS) and MLflow registration are complete and reproducible from the saved tables.
