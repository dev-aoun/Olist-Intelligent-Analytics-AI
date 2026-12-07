# Phase 8 — ML Architecture: Late-Delivery Prediction

## 1. Objective

Predict whether a delivered order will arrive late (`late_delivery_flag` = 1), using only information available at purchase/approval time, so the business can act before the delivery fails.

## 2. Why this model matters

Phase 7 proved late delivery is strongly linked to low review scores (late mean 2.57 vs on-time 4.29, Cohen's d −1.45). A model that flags risky orders early lets operations intervene — for example, by prioritising the shipment or warning the customer — instead of learning about the problem from a 1-star review.

## 3. Notebooks

- `NB_Olist_ML_Modeling` (19 cells): feature building, time split, training, evaluation, SHAP, predictions, batch scoring, charts, MLflow, model artifact, run log, summary.
- `NB_Olist_ML_Validation` (6 cells): 13 independent checks, all must PASS.
- Pipeline `PL_Olist_ML_Modeling`: modeling first, validation second (only on success), no schedule, run once.

## 4. Target and population

- Target: `late_delivery_flag` (Integer 1/0) from `fact_orders`.
- Training rows: delivered orders with flag in (0, 1) — about 96,478 rows, 8.11% late. Undelivered orders (NULL flag, 2,965) have no outcome to predict and are excluded.
- The target is imbalanced. PR-AUC is the primary metric; accuracy is reported only alongside PR-AUC and F1 so the accuracy trap stays visible.

## 5. Leakage table

| Feature | Allowed? | Reason |
|---|---|---|
| order_item_count, order_item_value, order_freight_value | Yes | Known at purchase |
| freight_ratio, freight_per_item, avg/max item price | Yes | Derived from purchase-time values |
| payment_record_count, order_payment_value, payment_type, max installments | Yes | Known at purchase |
| estimated_days (promised window) | Yes | Known at purchase — the promise, not the outcome |
| distinct sellers / products / categories per order | Yes | Known at purchase |
| dominant product category, product weight / dimensions | Yes | Known at purchase |
| customer region (built from customer_state) | Yes | Known at purchase |
| purchase month, day of week, hour, is_weekend | Yes | Known at purchase |
| delivery_days, delay_days | NO | Known only after delivery |
| order_delivered_carrier_date, order_delivered_customer_date | NO | Known only after delivery |
| order_status (final) | NO | Final status is known only later |
| review_score, review text, review dates | NO | Reviews happen after delivery |
| late_delivery_flag as a feature | NO | That is the target |

The modeling notebook asserts that no forbidden column survives into the feature table, and the validation notebook checks it independently.

## 6. Split

Time-based 70% train / 10% validation / 20% test, ordered by `order_purchase_timestamp`. Validation tunes the decision threshold and picks the model; the test set is never used for any decision. This is a deliberate change from a plain 80/20 split: a threshold tuned on the test set would make the reported F1 optimistic.

## 7. Preprocessing

- Categorical (customer_region, dominant_category, dominant_payment_type): one-hot encoding, unknown categories ignored. Rare product categories are grouped into "Other" (top 14 kept).
- Numeric: passed through for trees; StandardScaler for Logistic Regression only.
- Class imbalance: Logistic Regression and Random Forest use class_weight balanced; XGBoost uses scale_pos_weight = negatives / positives (about 11.3).

## 8. Models

| Model | Role |
|---|---|
| Dummy (most_frequent) | Floor: predicts every order on-time |
| Dummy (stratified) | Floor: random predictions at the base rate |
| Logistic Regression | Simple, interpretable baseline |
| Random Forest (300 trees) | Strong non-linear baseline |
| XGBoost (300 trees, depth 6) | Expected best model |

## 9. Evaluation

- Metrics on the test set: PR-AUC, ROC-AUC, F1, precision, recall, accuracy — at threshold 0.5 and at the validation-tuned threshold (max F1 on validation).
- Best model = highest test PR-AUC among the real models (never a Dummy).
- Explainability: SHAP (TreeExplainer for tree models) on a 2,000-row test sample, mean |SHAP| per feature. Falls back to native importance if SHAP fails.
- MLflow: one experiment (`Olist_ML_Late_Delivery`), params + metrics per model, best model registered as `Olist_Late_Delivery_Best`. Logging runs after all tables are saved.

## 10. Outputs

- `analytics_ml_features`, `ml_model_results`, `ml_predictions`, `ml_feature_importance`, `ml_late_delivery_scores`, `ml_run_log`, `ml_validation_results`.
- Batch scoring: the best model scores ALL delivered orders into `ml_late_delivery_scores` (for the Power BI high-risk visuals). The fitted pipeline is also saved as a `.joblib` file in Lakehouse Files (`Files/phase_8_models/`) as a backup to MLflow registration.
- Charts in Lakehouse Files: `phase_8_pr_curves.png`, `phase_8_roc_curves.png`, `phase_8_confusion_matrix.png`, `phase_8_feature_importance.png`.
- Power BI: results are shown later from the saved tables only. No 4th report page in this phase.
