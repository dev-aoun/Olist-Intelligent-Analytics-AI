# Phase 8 — ML Data Dictionary

## 1. `analytics_ml_features` (one row per delivered order, overwrite)

| Column | Type | Meaning |
|---|---|---|
| order_id | String | Order key |
| order_purchase_timestamp | Timestamp | Purchase time (used for the time split) |
| late_delivery_flag | Integer | Target: 1 = late, 0 = on-time |
| order_item_count | Integer | Items in the order |
| order_item_value | Double | Total item value (BRL) |
| order_freight_value | Double | Total freight (BRL) |
| payment_record_count | Integer | Payment records for the order |
| order_payment_value | Double | Total payment value (BRL) |
| estimated_days | Double | Promised delivery window in days (known at purchase) |
| distinct_sellers | Integer | Distinct sellers in the order |
| distinct_products | Integer | Distinct products in the order |
| distinct_categories | Integer | Distinct product categories in the order |
| items_total_price | Double | Sum of item prices (BRL) |
| items_total_freight | Double | Sum of item freight (BRL) |
| avg_item_price | Double | Average item price (BRL) |
| max_item_price | Double | Highest item price (BRL) |
| total_weight_g | Double | Total product weight in grams |
| max_length_cm | Double | Longest product length in cm |
| avg_product_photos_qty | Double | Average product photo count |
| max_installments | Integer | Highest installment count in the order |
| distinct_payment_types | Integer | Distinct payment types in the order |
| customer_region | String | North / Northeast / Central-West / Southeast / South / Unknown |
| dominant_category | String | Category of the highest-price item (top 14 kept, rest "Other" in modeling) |
| dominant_payment_type | String | Payment type of the largest payment |
| purchase_month | Integer | Purchase month (1–12) |
| purchase_dayofweek | Integer | Purchase day of week (1 = Sunday) |
| purchase_hour | Integer | Purchase hour (0–23) |
| is_weekend | Integer | 1 if purchase was Saturday/Sunday, else 0 |
| freight_ratio | Double | Freight / item value |
| freight_per_item | Double | Freight / item count |
| split | String | train / validation / test |
| ml_run_id | String | Modeling run id |
| ml_processed_at | Timestamp | Row write time |

## 2. `ml_model_results` (one row per model, overwrite)

| Column | Type | Meaning |
|---|---|---|
| model_name | String | Dummy (most_frequent), Dummy (stratified), Logistic Regression, Random Forest, XGBoost |
| pr_auc | Double | Test PR-AUC (primary metric) |
| roc_auc | Double | Test ROC-AUC |
| f1_default / precision_default / recall_default / accuracy_default | Double | Test metrics at threshold 0.5 |
| threshold_tuned | Double | Threshold picked on the validation set (max F1) |
| f1_tuned / precision_tuned / recall_tuned / accuracy_tuned | Double | Test metrics at the tuned threshold |
| train_rows / validation_rows / test_rows | Integer | Split sizes |
| fit_seconds | Double | Training time in seconds |
| ml_run_id | String | Modeling run id |

## 3. `ml_predictions` (best model, test set only, overwrite)

| Column | Type | Meaning |
|---|---|---|
| order_id | String | Order key |
| actual_late | Integer | True label (1 = late, 0 = on-time) |
| predicted_probability | Double | Best model P(late), 0–1 |
| predicted_label | Integer | 1 if probability >= tuned threshold, else 0 |
| model_name | String | Best model name |
| threshold_used | Double | Tuned threshold applied |
| split | String | Always "test" |
| ml_run_id | String | Modeling run id |
| ml_processed_at | String | Run timestamp (ISO) |

## 4. `ml_feature_importance` (best model, overwrite)

| Column | Type | Meaning |
|---|---|---|
| feature | String | Feature name (after one-hot encoding) |
| mean_abs_shap | Double | Mean absolute SHAP value (or native importance if SHAP fell back) |
| rank | Integer | 1 = most important |
| model_name | String | Best model name |
| importance_method | String | SHAP or native |
| ml_run_id | String | Modeling run id |

## 5. `ml_late_delivery_scores` (best model, ALL delivered orders, overwrite)

| Column | Type | Meaning |
|---|---|---|
| order_id | String | Order key |
| purchase_timestamp | Timestamp | Purchase time |
| late_delivery_probability | Double | Best model P(late), 0–1 |
| predicted_label | Integer | 1 if probability >= tuned threshold, else 0 |
| risk_category | String | HIGH_RISK or BELOW_THRESHOLD |
| actual_late | Integer | True label (1 = late, 0 = on-time) |
| split | String | train / validation / test |
| model_name | String | Best model name |
| threshold_used | Double | Tuned threshold applied |
| ml_run_id | String | Modeling run id |
| ml_processed_at | String | Run timestamp (ISO) |

## 6. `ml_run_log` (append)

| Column | Type | Meaning |
|---|---|---|
| ml_run_id | String | Modeling run id |
| table_name | String | Output table name |
| row_count | Long | Rows written |
| column_count | Integer | Columns written |
| run_timestamp | String | Run timestamp (ISO) |
| run_status | String | SUCCESS |

## 7. `ml_validation_results` (append)

| Column | Type | Meaning |
|---|---|---|
| validation_run_id | String | Validation run id |
| check_name | String | One of the 12 check names |
| status | String | PASS or FAIL |
| validation_timestamp | String | Validation timestamp (ISO) |
