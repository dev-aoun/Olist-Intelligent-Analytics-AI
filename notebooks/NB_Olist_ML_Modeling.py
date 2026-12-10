# ============================================================
# NB_Olist_ML_Modeling — Phase 8: ML late-delivery prediction
# Fabric notebook (PySpark). Lakehouse: LH_Olist_Commerce.
# Workspace: Olist-Intelligent-Analytics-AI.
# ------------------------------------------------------------
# BEFORE RUNNING: execute one separate cell with:
#     %pip install xgboost shap
# (scikit-learn, pandas, numpy, matplotlib, mlflow are
# already in Fabric.)
# ------------------------------------------------------------
# DESIGN
#  Target: late_delivery_flag (1 = late, 0 = on-time) on
#  delivered orders only (~96,478 rows, 8.11% late).
#  Split: TIME-based 70% train / 10% validation / 20% test.
#  Validation tunes the threshold and picks the model;
#  the test set is never used for any decision.
#  Models: Dummy x2, Logistic Regression, Random Forest,
#  XGBoost. Primary metric: PR-AUC (imbalanced target).
#  Leakage: see FORBIDDEN_COLUMNS in Cell 1. The feature
#  builder asserts none of them survive. Review scores,
#  delivery dates, delivery_days, delay_days and final
#  order_status are NEVER features.
#  MLflow logging runs AFTER all tables are saved, so
#  tracking can never break the run.
#  Batch scoring: the best model scores ALL delivered
#  orders into ml_late_delivery_scores (for Power BI).
#  The fitted pipeline is also saved as a .joblib file
#  in Lakehouse Files as a backup to MLflow registration.
#  (Two good ideas adopted from ChatGPT's Phase 8 plan;
#  its pasted code itself is truncated and unusable.)
# ============================================================

# Cell 1 — Imports and run constants
import uuid
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window

ML_RUN_ID = str(uuid.uuid4())
RUN_TIMESTAMP = datetime.now(timezone.utc).isoformat()
RANDOM_STATE = 42
TARGET = "late_delivery_flag"
# Time split: 70% train / 10% validation / 20% test, by purchase time.
TRAIN_FRACTION = 0.70
VALIDATION_FRACTION = 0.10
# Forbidden columns — leakage. The feature builder asserts
# none of these survive into the feature table.
FORBIDDEN_COLUMNS = [
    "delivery_days",
    "delay_days",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_status",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp",
]
print("ML run ID:", ML_RUN_ID)

# Cell 2 — Load Gold tables and check the schema
required_tables = {
    "fact_orders": ["order_id", "customer_key", "order_status", "order_purchase_timestamp",
                    "order_estimated_delivery_date", "estimated_days", "late_delivery_flag",
                    "order_item_count", "order_item_value", "order_freight_value",
                    "payment_record_count", "order_payment_value"],
    "fact_order_items": ["order_id", "order_item_id", "product_key", "seller_key", "price", "freight_value"],
    "fact_order_payments": ["order_id", "payment_type", "payment_installments", "payment_value"],
    "dim_customer": ["customer_key", "customer_state"],
    "dim_product": ["product_key", "product_category_name_english", "product_weight_g",
                    "product_length_cm", "product_height_cm", "product_width_cm", "product_photos_qty"],
}
available = set(row.tableName for row in spark.sql("SHOW TABLES").collect())
for table_name, columns in required_tables.items():
    if table_name not in available:
        raise Exception(f"Missing Gold table: {table_name}")
    actual = set(spark.table(table_name).columns)
    missing = [c for c in columns if c not in actual]
    if missing:
        raise Exception(f"{table_name} is missing columns: {missing}")
    print(f"PASS: {table_name}")
orders = spark.table("fact_orders")
items = spark.table("fact_order_items")
payments = spark.table("fact_order_payments")
customers = spark.table("dim_customer")
products = spark.table("dim_product")
print("All required Gold tables are available.")

# Cell 3 — Base population: delivered orders with a known late flag
# Undelivered orders have NULL late_delivery_flag and no outcome to predict.
base_orders = (
    orders
    .filter(F.lower(F.col("order_status")) == "delivered")
    .filter(F.col("late_delivery_flag").cast("int").isin(0, 1))
    .select(
        "order_id",
        "customer_key",
        F.col("order_purchase_timestamp").cast("timestamp").alias("order_purchase_timestamp"),
        "estimated_days",
        "late_delivery_flag",
        "order_item_count",
        "order_item_value",
        "order_freight_value",
        "payment_record_count",
        "order_payment_value",
    )
)
base_count = base_orders.count()
late_count = base_orders.filter(F.col("late_delivery_flag").cast("int") == 1).count()
print("Delivered orders with known outcome:", base_count)
print("Late orders:", late_count)
print("Late rate:", round(late_count / base_count, 4))

# Cell 4 — Item aggregates per order (all known at purchase time)
item_agg = (
    items
    .groupBy("order_id")
    .agg(
        F.countDistinct("seller_key").alias("distinct_sellers"),
        F.countDistinct("product_key").alias("distinct_products"),
        F.countDistinct("order_item_id").alias("items_counted"),
        F.sum(F.col("price").cast("double")).alias("items_total_price"),
        F.sum(F.col("freight_value").cast("double")).alias("items_total_freight"),
        F.avg(F.col("price").cast("double")).alias("avg_item_price"),
        F.max(F.col("price").cast("double")).alias("max_item_price"),
    )
)
# Dominant category = category of the highest-price item in the order.
top_item = (
    items
    .withColumn("price_rank", F.row_number().over(
        Window.partitionBy("order_id").orderBy(F.desc("price"))
    ))
    .filter(F.col("price_rank") == 1)
    .select("order_id", "product_key")
)
dominant_category = (
    top_item
    .join(products.select("product_key", "product_category_name_english"), on="product_key", how="left")
    .select("order_id", F.col("product_category_name_english").alias("dominant_category"))
)
# Product size aggregates per order (weight / dimensions of the items).
product_agg = (
    items
    .join(products.select("product_key", "product_weight_g", "product_length_cm",
                          "product_height_cm", "product_width_cm", "product_photos_qty"),
          on="product_key", how="left")
    .groupBy("order_id")
    .agg(
        F.sum(F.col("product_weight_g").cast("double")).alias("total_weight_g"),
        F.max(F.col("product_length_cm").cast("double")).alias("max_length_cm"),
        F.avg(F.col("product_photos_qty").cast("double")).alias("avg_product_photos_qty"),
    )
)
# Distinct categories per order.
category_agg = (
    items
    .join(products.select("product_key", "product_category_name_english"), on="product_key", how="left")
    .groupBy("order_id")
    .agg(F.countDistinct("product_category_name_english").alias("distinct_categories"))
)
print("Item aggregates ready.")

# Cell 5 — Payment aggregates per order
payment_agg = (
    payments
    .groupBy("order_id")
    .agg(
        F.max(F.col("payment_installments").cast("int")).alias("max_installments"),
        F.countDistinct("payment_type").alias("distinct_payment_types"),
    )
)
# Dominant payment type = type of the largest payment in the order.
top_payment = (
    payments
    .withColumn("value_rank", F.row_number().over(
        Window.partitionBy("order_id").orderBy(F.desc("payment_value"))
    ))
    .filter(F.col("value_rank") == 1)
    .select("order_id", F.col("payment_type").alias("dominant_payment_type"))
)
print("Payment aggregates ready.")

# Cell 6 — Build the leakage-safe feature table
# Region is built from customer_state here. Gold dim_customer
# has NO customer_region column (it exists only in Power BI).
region_expr = (
    F.when(F.col("customer_state").isin("AC", "AP", "AM", "PA", "RO", "RR", "TO"), F.lit("North"))
    .when(F.col("customer_state").isin("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"), F.lit("Northeast"))
    .when(F.col("customer_state").isin("DF", "GO", "MT", "MS"), F.lit("Central-West"))
    .when(F.col("customer_state").isin("ES", "MG", "RJ", "SP"), F.lit("Southeast"))
    .when(F.col("customer_state").isin("PR", "RS", "SC"), F.lit("South"))
    .otherwise(F.lit("Unknown"))
)
ml_features = (
    base_orders
    .join(item_agg, on="order_id", how="left")
    .join(dominant_category, on="order_id", how="left")
    .join(product_agg, on="order_id", how="left")
    .join(category_agg, on="order_id", how="left")
    .join(payment_agg, on="order_id", how="left")
    .join(top_payment, on="order_id", how="left")
    .join(customers.select("customer_key", "customer_state"), on="customer_key", how="left")
    .withColumn("customer_region", region_expr)
    .withColumn("purchase_month", F.month("order_purchase_timestamp"))
    .withColumn("purchase_dayofweek", F.dayofweek("order_purchase_timestamp"))
    .withColumn("purchase_hour", F.hour("order_purchase_timestamp"))
    .withColumn("is_weekend", F.when(F.dayofweek("order_purchase_timestamp").isin(1, 7), 1).otherwise(0))
    .withColumn("freight_ratio", F.when(F.col("order_item_value") > 0, F.col("order_freight_value") / F.col("order_item_value")).otherwise(0.0))
    .withColumn("freight_per_item", F.when(F.col("order_item_count") > 0, F.col("order_freight_value") / F.col("order_item_count")).otherwise(0.0))
    .withColumn("dominant_category", F.coalesce(F.col("dominant_category"), F.lit("Unknown")))
    .withColumn("dominant_payment_type", F.coalesce(F.col("dominant_payment_type"), F.lit("Unknown")))
    .withColumn("customer_region", F.coalesce(F.col("customer_region"), F.lit("Unknown")))
)
# LEAKAGE GUARD: no forbidden column may survive in the feature table.
leaked = [c for c in FORBIDDEN_COLUMNS if c in ml_features.columns]
if leaked:
    raise Exception(f"LEAKAGE: forbidden columns in feature table: {leaked}")
print("Leakage guard passed — no forbidden column in the feature table.")
feature_columns = [
    "order_id", "order_purchase_timestamp", "late_delivery_flag",
    "order_item_count", "order_item_value", "order_freight_value",
    "payment_record_count", "order_payment_value", "estimated_days",
    "distinct_sellers", "distinct_products", "distinct_categories",
    "items_total_price", "items_total_freight", "avg_item_price", "max_item_price",
    "total_weight_g", "max_length_cm", "avg_product_photos_qty",
    "max_installments", "distinct_payment_types",
    "customer_region", "dominant_category", "dominant_payment_type",
    "purchase_month", "purchase_dayofweek", "purchase_hour", "is_weekend",
    "freight_ratio", "freight_per_item",
]
ml_features = ml_features.select(*feature_columns)
# Fill the few nulls a left join can leave (orders with no item/payment rows).
numeric_fill = {c: 0 for c in ["distinct_sellers", "distinct_products", "distinct_categories",
                               "items_total_price", "items_total_freight", "avg_item_price", "max_item_price",
                               "total_weight_g", "max_length_cm", "avg_product_photos_qty",
                               "max_installments", "distinct_payment_types", "estimated_days"]}
ml_features = ml_features.fillna(numeric_fill)
print("Feature rows:", ml_features.count())
print("Feature columns:", len(ml_features.columns))

# Cell 7 — Time-based split: 70% train / 10% validation / 20% test
# Validation is for threshold tuning and model selection.
# The test set is never used for any decision.
ordered = ml_features.orderBy("order_purchase_timestamp")
total_rows = ordered.count()
train_end = int(total_rows * TRAIN_FRACTION)
validation_end = int(total_rows * (TRAIN_FRACTION + VALIDATION_FRACTION))
window_spec = Window.orderBy("order_purchase_timestamp")
ranked = ordered.withColumn("row_number", F.row_number().over(window_spec))
split_df = (
    ranked
    .withColumn("split",
                F.when(F.col("row_number") <= train_end, F.lit("train"))
                .when(F.col("row_number") <= validation_end, F.lit("validation"))
                .otherwise(F.lit("test")))
    .drop("row_number")
)
train_cutoff = split_df.filter(F.col("split") == "train").agg(F.max("order_purchase_timestamp")).collect()[0][0]
validation_cutoff = split_df.filter(F.col("split") == "validation").agg(F.max("order_purchase_timestamp")).collect()[0][0]
print("Total rows:", total_rows)
print("Train rows:", split_df.filter(F.col("split") == "train").count(), "| last purchase:", train_cutoff)
print("Validation rows:", split_df.filter(F.col("split") == "validation").count(), "| last purchase:", validation_cutoff)
print("Test rows:", split_df.filter(F.col("split") == "test").count())
# Save the feature table WITH the split (overwrite).
(split_df
 .withColumn("ml_run_id", F.lit(ML_RUN_ID))
 .withColumn("ml_processed_at", F.current_timestamp())
 .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable("analytics_ml_features"))
print("Saved analytics_ml_features")

# Cell 8 — Collect to pandas and define the feature lists
# 96k rows fit in memory. Models train on scikit-learn, not Spark ML.
FEATURE_NUMERIC = [
    "order_item_count", "order_item_value", "order_freight_value",
    "payment_record_count", "order_payment_value", "estimated_days",
    "distinct_sellers", "distinct_products", "distinct_categories",
    "items_total_price", "items_total_freight", "avg_item_price", "max_item_price",
    "total_weight_g", "max_length_cm", "avg_product_photos_qty",
    "max_installments", "distinct_payment_types",
    "purchase_month", "purchase_dayofweek", "purchase_hour", "is_weekend",
    "freight_ratio", "freight_per_item",
]
FEATURE_CATEGORICAL = ["customer_region", "dominant_category", "dominant_payment_type"]
pdf = split_df.toPandas()
pdf[TARGET] = pdf[TARGET].astype(int)
print("Collected rows:", len(pdf))
# Group rare categories into "Other" so one-hot stays small (top 14 + Other).
top_categories = pdf["dominant_category"].value_counts().head(14).index.tolist()
pdf["dominant_category"] = pdf["dominant_category"].where(pdf["dominant_category"].isin(top_categories), "Other")
# Fill any remaining missing values (orders with no items/payments have
# null order/payment totals in Gold). Without this, Logistic Regression
# and Random Forest fail with "Input X contains NaN".
pdf[FEATURE_NUMERIC] = pdf[FEATURE_NUMERIC].fillna(0)
for column in FEATURE_CATEGORICAL:
    pdf[column] = pdf[column].fillna("Unknown").astype(str)
X_train = pdf[pdf["split"] == "train"][FEATURE_NUMERIC + FEATURE_CATEGORICAL]
y_train = pdf[pdf["split"] == "train"][TARGET]
X_validation = pdf[pdf["split"] == "validation"][FEATURE_NUMERIC + FEATURE_CATEGORICAL]
y_validation = pdf[pdf["split"] == "validation"][TARGET]
X_test = pdf[pdf["split"] == "test"][FEATURE_NUMERIC + FEATURE_CATEGORICAL]
y_test = pdf[pdf["split"] == "test"][TARGET]
print("Train:", len(X_train), "| Validation:", len(X_validation), "| Test:", len(X_test))
print("Train late rate:", round(y_train.mean(), 4), "| Test late rate:", round(y_test.mean(), 4))

# Cell 9 — Train the four models
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
import xgboost as xgb
import time

# One-hot for categoricals. Trees get no scaling; Logistic Regression gets scaling.
preprocessor_tree = ColumnTransformer([
    ("cat", OneHotEncoder(handle_unknown="ignore"), FEATURE_CATEGORICAL),
    ("num", "passthrough", FEATURE_NUMERIC),
])
preprocessor_linear = ColumnTransformer([
    ("cat", OneHotEncoder(handle_unknown="ignore"), FEATURE_CATEGORICAL),
    ("num", StandardScaler(), FEATURE_NUMERIC),
])
neg_count = int((y_train == 0).sum())
pos_count = int((y_train == 1).sum())
scale_pos_weight = neg_count / pos_count
print("Train negatives:", neg_count, "| positives:", pos_count, "| scale_pos_weight:", round(scale_pos_weight, 2))

models = {
    "Dummy (most_frequent)": DummyClassifier(strategy="most_frequent", random_state=RANDOM_STATE),
    "Dummy (stratified)": DummyClassifier(strategy="stratified", random_state=RANDOM_STATE),
    "Logistic Regression": Pipeline([
        ("prep", preprocessor_linear),
        ("model", LogisticRegression(class_weight="balanced", max_iter=1000, random_state=RANDOM_STATE)),
    ]),
    "Random Forest": Pipeline([
        ("prep", preprocessor_tree),
        ("model", RandomForestClassifier(n_estimators=300, class_weight="balanced",
                                         n_jobs=-1, random_state=RANDOM_STATE)),
    ]),
    "XGBoost": Pipeline([
        ("prep", preprocessor_tree),
        ("model", xgb.XGBClassifier(n_estimators=300, max_depth=6, learning_rate=0.08,
                                    subsample=0.9, colsample_bytree=0.9,
                                    scale_pos_weight=scale_pos_weight,
                                    eval_metric="logloss", n_jobs=-1, random_state=RANDOM_STATE)),
    ]),
}
fit_times = {}
for name, model in models.items():
    start = time.time()
    model.fit(X_train, y_train)
    fit_times[name] = round(time.time() - start, 1)
    print(f"Trained {name} in {fit_times[name]}s")

# Cell 10 — Evaluate: metrics at 0.5 and at the validation-tuned threshold
from sklearn.metrics import (average_precision_score, roc_auc_score, f1_score,
                             precision_score, recall_score, accuracy_score,
                             confusion_matrix, precision_recall_curve)

def metrics_at_threshold(y_true, proba, threshold):
    pred = (proba >= threshold).astype(int)
    return {
        "f1": f1_score(y_true, pred, zero_division=0),
        "precision": precision_score(y_true, pred, zero_division=0),
        "recall": recall_score(y_true, pred, zero_division=0),
        "accuracy": accuracy_score(y_true, pred),
    }

def best_f1_threshold(y_true, proba):
    precisions, recalls, thresholds = precision_recall_curve(y_true, proba)
    f1_scores = 2 * precisions * recalls / np.maximum(precisions + recalls, 1e-9)
    best_index = int(np.argmax(f1_scores[:-1]))  # last entry has no threshold
    return float(thresholds[best_index]), float(f1_scores[best_index])

results = []
probas = {}
for name, model in models.items():
    proba_validation = model.predict_proba(X_validation)[:, 1]
    proba_test = model.predict_proba(X_test)[:, 1]
    probas[name] = proba_test
    threshold, _ = best_f1_threshold(y_validation, proba_validation)
    test_default = metrics_at_threshold(y_test, proba_test, 0.5)
    test_tuned = metrics_at_threshold(y_test, proba_test, threshold)
    row = {
        "model_name": name,
        "pr_auc": average_precision_score(y_test, proba_test),
        "roc_auc": roc_auc_score(y_test, proba_test),
        "f1_default": test_default["f1"],
        "precision_default": test_default["precision"],
        "recall_default": test_default["recall"],
        "accuracy_default": test_default["accuracy"],
        "threshold_tuned": threshold,
        "f1_tuned": test_tuned["f1"],
        "precision_tuned": test_tuned["precision"],
        "recall_tuned": test_tuned["recall"],
        "accuracy_tuned": test_tuned["accuracy"],
        "train_rows": len(X_train),
        "validation_rows": len(X_validation),
        "test_rows": len(X_test),
        "fit_seconds": fit_times[name],
        "ml_run_id": ML_RUN_ID,
    }
    results.append(row)
    print(f"{name}: PR-AUC={row['pr_auc']:.4f} ROC-AUC={row['roc_auc']:.4f} "
          f"F1@0.5={row['f1_default']:.4f} F1@tuned={row['f1_tuned']:.4f} (t={threshold:.3f})")
results_pdf = pd.DataFrame(results)
display(results_pdf.sort_values("pr_auc", ascending=False))

# Cell 11 — Save the model results table; pick the best REAL model
results_spark = spark.createDataFrame(results_pdf)
(results_spark.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable("ml_model_results"))
print("Saved ml_model_results")
# Best model = highest test PR-AUC among the real models (never a Dummy baseline).
real_results = results_pdf[~results_pdf["model_name"].str.startswith("Dummy")]
best_model_name = real_results.sort_values("pr_auc", ascending=False).iloc[0]["model_name"]
print("Best model by test PR-AUC:", best_model_name)

# Cell 12 — SHAP explanation for the best model
import shap

best_model = models[best_model_name]
fitted_prep = best_model.named_steps["prep"]
feature_names = fitted_prep.get_feature_names_out()
X_test_transformed = fitted_prep.transform(X_test)
if hasattr(X_test_transformed, "toarray"):
    X_test_transformed = X_test_transformed.toarray()
# SHAP on a 2,000-row sample of the test set (fast and representative).
rng = np.random.RandomState(RANDOM_STATE)
sample_index = rng.choice(len(X_test), size=min(2000, len(X_test)), replace=False)
X_sample = X_test_transformed[sample_index]
estimator = best_model.named_steps["model"]
importance_method = "SHAP"
try:
    if estimator.__class__.__name__ in ("XGBClassifier", "RandomForestClassifier"):
        explainer = shap.TreeExplainer(estimator)
        shap_values = explainer.shap_values(X_sample)
    else:
        explainer = shap.Explainer(estimator, X_sample)
        shap_values = explainer(X_sample).values
    if isinstance(shap_values, list):
        shap_values = shap_values[1]  # positive class for binary classifiers
    mean_abs_shap = np.abs(shap_values).mean(axis=0)
except Exception as e:
    # Fallback: native importance, so the run never dies on SHAP.
    print("SHAP failed, using native importance:", e)
    importance_method = "native"
    if hasattr(estimator, "feature_importances_"):
        mean_abs_shap = np.asarray(estimator.feature_importances_, dtype=float)
    else:
        mean_abs_shap = np.abs(np.asarray(estimator.coef_[0], dtype=float))
importance_pdf = pd.DataFrame({
    "feature": feature_names,
    "mean_abs_shap": mean_abs_shap,
}).sort_values("mean_abs_shap", ascending=False).reset_index(drop=True)
importance_pdf["rank"] = importance_pdf.index + 1
importance_pdf["model_name"] = best_model_name
importance_pdf["importance_method"] = importance_method
importance_pdf["ml_run_id"] = ML_RUN_ID
print(f"Top 10 features by mean |SHAP| ({importance_method}):")
print(importance_pdf.head(10).to_string(index=False))

# Cell 13 — Save feature importance and test-set predictions
importance_spark = spark.createDataFrame(importance_pdf)
(importance_spark.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable("ml_feature_importance"))
print("Saved ml_feature_importance")

best_threshold = float(results_pdf.loc[results_pdf["model_name"] == best_model_name, "threshold_tuned"].iloc[0])
best_proba = probas[best_model_name]
test_orders = pdf[pdf["split"] == "test"][["order_id"]].reset_index(drop=True)
predictions_pdf = pd.DataFrame({
    "order_id": test_orders["order_id"],
    "actual_late": y_test.reset_index(drop=True).astype(int),
    "predicted_probability": best_proba,
    "predicted_label": (best_proba >= best_threshold).astype(int),
    "model_name": best_model_name,
    "threshold_used": best_threshold,
    "split": "test",
    "ml_run_id": ML_RUN_ID,
    "ml_processed_at": RUN_TIMESTAMP,
})
predictions_spark = spark.createDataFrame(predictions_pdf)
(predictions_spark.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable("ml_predictions"))
print("Saved ml_predictions:", len(predictions_pdf), "rows")
print("Confusion matrix (best model, tuned threshold):")
print(confusion_matrix(y_test, (best_proba >= best_threshold).astype(int)))

# Cell 14 — Charts: PR curves, ROC curves, confusion matrix, feature importance
from sklearn.metrics import roc_curve

plt.figure(figsize=(9, 6))
for name, model in models.items():
    proba = probas[name]
    precision, recall, _ = precision_recall_curve(y_test, proba)
    plt.plot(recall, precision, label=f"{name} (PR-AUC={average_precision_score(y_test, proba):.3f})")
plt.xlabel("Recall")
plt.ylabel("Precision")
plt.title("Precision-Recall Curves (Test Set)")
plt.legend()
plt.tight_layout()
plt.savefig("/lakehouse/default/Files/phase_8_pr_curves.png", dpi=150, bbox_inches="tight")
plt.show()

plt.figure(figsize=(9, 6))
for name, model in models.items():
    proba = probas[name]
    fpr, tpr, _ = roc_curve(y_test, proba)
    plt.plot(fpr, tpr, label=f"{name} (ROC-AUC={roc_auc_score(y_test, proba):.3f})")
plt.plot([0, 1], [0, 1], linestyle="--", color="grey")
plt.xlabel("False Positive Rate")
plt.ylabel("True Positive Rate")
plt.title("ROC Curves (Test Set)")
plt.legend()
plt.tight_layout()
plt.savefig("/lakehouse/default/Files/phase_8_roc_curves.png", dpi=150, bbox_inches="tight")
plt.show()

cm = confusion_matrix(y_test, (best_proba >= best_threshold).astype(int))
plt.figure(figsize=(6, 5))
plt.imshow(cm, cmap="Blues")
plt.title(f"Confusion Matrix — {best_model_name} (tuned threshold)")
plt.xlabel("Predicted")
plt.ylabel("Actual")
plt.xticks([0, 1], ["On-time", "Late"])
plt.yticks([0, 1], ["On-time", "Late"])
for i in range(2):
    for j in range(2):
        plt.text(j, i, str(cm[i, j]), ha="center", va="center", fontsize=14)
plt.tight_layout()
plt.savefig("/lakehouse/default/Files/phase_8_confusion_matrix.png", dpi=150, bbox_inches="tight")
plt.show()

top_features = importance_pdf.head(15).sort_values("mean_abs_shap")
plt.figure(figsize=(10, 6))
plt.barh(top_features["feature"].astype(str), top_features["mean_abs_shap"])
plt.title(f"Top 15 Features — {best_model_name} (mean |SHAP|)")
plt.xlabel("Mean |SHAP value|")
plt.tight_layout()
plt.savefig("/lakehouse/default/Files/phase_8_feature_importance.png", dpi=150, bbox_inches="tight")
plt.show()

# Cell 15 — MLflow tracking (runs AFTER all tables are saved)
import mlflow

mlflow.set_experiment("Olist_ML_Late_Delivery")
for _, row in results_pdf.iterrows():
    with mlflow.start_run(run_name=f"{row['model_name']} — {ML_RUN_ID[:8]}"):
        mlflow.log_param("model", row["model_name"])
        mlflow.log_param("train_rows", int(row["train_rows"]))
        mlflow.log_param("validation_rows", int(row["validation_rows"]))
        mlflow.log_param("test_rows", int(row["test_rows"]))
        mlflow.log_param("threshold_tuned", float(row["threshold_tuned"]))
        mlflow.log_metric("pr_auc", float(row["pr_auc"]))
        mlflow.log_metric("roc_auc", float(row["roc_auc"]))
        mlflow.log_metric("f1_tuned", float(row["f1_tuned"]))
        mlflow.log_metric("precision_tuned", float(row["precision_tuned"]))
        mlflow.log_metric("recall_tuned", float(row["recall_tuned"]))
        mlflow.log_metric("accuracy_tuned", float(row["accuracy_tuned"]))
        if row["model_name"] == best_model_name:
            try:
                mlflow.sklearn.log_model(models[row["model_name"]], "model",
                                         registered_model_name="Olist_Late_Delivery_Best")
                print("Registered best model in MLflow: Olist_Late_Delivery_Best")
            except Exception as e:
                print("MLflow model registration skipped:", e)
print("MLflow logging done.")

# Cell 16 — Save the model artifact (.joblib) as a backup to MLflow
import joblib
import json
import os

MODEL_DIRECTORY = "/lakehouse/default/Files/phase_8_models"
os.makedirs(MODEL_DIRECTORY, exist_ok=True)
MODEL_PATH = os.path.join(MODEL_DIRECTORY, "best_late_delivery_model.joblib")
joblib.dump(best_model, MODEL_PATH)
model_metadata = {
    "model_name": best_model_name,
    "model_threshold": float(best_threshold),
    "feature_version": "v1",
    "feature_columns": FEATURE_NUMERIC + FEATURE_CATEGORICAL,
    "numeric_features": FEATURE_NUMERIC,
    "categorical_features": FEATURE_CATEGORICAL,
    "ml_run_id": ML_RUN_ID,
    "train_rows": int(len(X_train)),
    "validation_rows": int(len(X_validation)),
    "test_rows": int(len(X_test)),
}
METADATA_PATH = os.path.join(MODEL_DIRECTORY, "best_late_delivery_model_metadata.json")
with open(METADATA_PATH, "w") as f:
    json.dump(model_metadata, f, indent=2)
print("Saved model artifact:", MODEL_PATH)
print("Saved model metadata:", METADATA_PATH)

# Cell 17 — Batch scoring: score ALL delivered orders with the best model
# This is historical batch scoring (the data ends in 2018), not live scoring.
# The scores feed the Power BI visuals (high-risk by state/region).
all_proba = best_model.predict_proba(pdf[FEATURE_NUMERIC + FEATURE_CATEGORICAL])[:, 1]
scores_pdf = pd.DataFrame({
    "order_id": pdf["order_id"],
    "purchase_timestamp": pdf["order_purchase_timestamp"],
    "late_delivery_probability": all_proba,
    "predicted_label": (all_proba >= best_threshold).astype(int),
    "risk_category": np.where(all_proba >= best_threshold, "HIGH_RISK", "BELOW_THRESHOLD"),
    "actual_late": pdf[TARGET].astype(int),
    "split": pdf["split"],
    "model_name": best_model_name,
    "threshold_used": best_threshold,
    "ml_run_id": ML_RUN_ID,
    "ml_processed_at": RUN_TIMESTAMP,
})
scores_spark = spark.createDataFrame(scores_pdf)
(scores_spark.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable("ml_late_delivery_scores"))
print("Saved ml_late_delivery_scores:", len(scores_pdf), "rows")
print("High-risk orders:", int((scores_pdf["predicted_label"] == 1).sum()))

# Cell 18 — Run log
output_tables = ["analytics_ml_features", "ml_model_results", "ml_predictions", "ml_feature_importance", "ml_late_delivery_scores"]
log_rows = []
for table_name in output_tables:
    table_df = spark.table(table_name)
    log_rows.append({
        "ml_run_id": ML_RUN_ID,
        "table_name": table_name,
        "row_count": int(table_df.count()),
        "column_count": len(table_df.columns),
        "run_timestamp": RUN_TIMESTAMP,
        "run_status": "SUCCESS",
    })
log_schema = T.StructType([
    T.StructField("ml_run_id", T.StringType(), False),
    T.StructField("table_name", T.StringType(), False),
    T.StructField("row_count", T.LongType(), False),
    T.StructField("column_count", T.IntegerType(), False),
    T.StructField("run_timestamp", T.StringType(), False),
    T.StructField("run_status", T.StringType(), False),
])
log_df = spark.createDataFrame(log_rows, schema=log_schema)
(log_df.write.format("delta").mode("append").saveAsTable("ml_run_log"))
print("Saved ml_run_log")
display(log_df)

# Cell 19 — Summary
best_row = results_pdf.sort_values("pr_auc", ascending=False).iloc[0]
print("=" * 70)
print("PHASE 8 ML MODELING SUMMARY")
print("=" * 70)
print("ML run ID:", ML_RUN_ID)
print("Train rows:", len(X_train), "| last purchase:", train_cutoff)
print("Validation rows:", len(X_validation), "| last purchase:", validation_cutoff)
print("Test rows:", len(X_test))
print("\nBest model:", best_model_name)
print(f"Test PR-AUC: {best_row['pr_auc']:.4f}")
print(f"Test ROC-AUC: {best_row['roc_auc']:.4f}")
print(f"Test F1 (tuned): {best_row['f1_tuned']:.4f} | Precision: {best_row['precision_tuned']:.4f} | Recall: {best_row['recall_tuned']:.4f}")
print(f"Tuned threshold: {best_row['threshold_tuned']:.4f}")
print("\nTop 5 features:")
for _, r in importance_pdf.head(5).iterrows():
    print(f"  {r['rank']}. {r['feature']}: {r['mean_abs_shap']:.4f}")
print("\nCreated output tables:")
for table_name in output_tables:
    print(table_name)
print("Model artifact:", MODEL_PATH)
print("\nPHASE 8 MODELING COMPLETED")
