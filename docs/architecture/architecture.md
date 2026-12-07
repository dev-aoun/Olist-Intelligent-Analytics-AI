# Olist Intelligent Commerce Analytics & AI Platform — Architecture

## 1. Business problem

Olist is a Brazilian e-commerce marketplace. Orders sometimes arrive late,
and late orders get bad reviews. Our business question:

**Can we predict late deliveries early, and explain in the customers' own
words why they hurt?**

Users: Olist leadership (executive decisions), operations/logistics team
(daily action), data team (runs the platform).

## 2. Solution overview
9 Olist CSVs (Kaggle)
|
v
Ingestion — Fabric Data Factory / Dataflow Gen2
(local pandas mirror for the viva demo)
|
v
BRONZE — raw Delta tables (no changes, + load timestamp + source file)
|
v
SILVER — clean, validated tables (types fixed, dates parsed,
missing values handled, duplicates removed,
Great Expectations checks)
|
v
GOLD — star schema (business-ready)
|
+---> Power BI (semantic model, DAX, RLS, 3-page report)
+---> ML (late-delivery prediction, SHAP, MLflow)
+---> GenAI (review intelligence, RAG summaries)
|
v
Decision memo + executive deck + viva demo


## 3. Bronze / Silver / Gold rules

- **Bronze:** exact copy of each CSV. Nothing cleaned. One table per file.
  Every row gets `ingested_at` and `source_file`. Re-running ingestion
  only adds new rows — this is how the late data drop is handled.
- **Silver:** one clean table per source. Dates parsed to real dates.
  Text trimmed. Missing values handled by a written rule per column
  (e.g. review text may stay empty — that is real, not an error).
  Duplicates removed. Great Expectations suite runs on every load.
- **Gold:** star schema only. No raw text, no cleaning logic — only
  business tables ready for BI and ML.

## 4. Star schema (Gold)

- **fact_orders** (one row per order): order_id, customer_key,
  order_purchase_timestamp, order_delivered_customer_date,
  order_estimated_delivery_date, is_late (delivered after estimated),
  delivery_days, order_status.
- **fact_order_items** (one row per item): order_id, product_key,
  seller_key, price, freight_value.
- **dim_customer**: customer_key, customer_id, city, state, zip prefix.
- **dim_seller**: seller_key, seller_id, city, state.
- **dim_product**: product_key, product_id, category (English, via the
  translation file), name length, description length, photo count,
  weight, length, height, width.
- **dim_date**: date_key, date, year, month, day, weekday, quarter.

Relationships: fact_orders → dim_customer, dim_date;
fact_order_items → fact_orders, dim_product, dim_seller.

## 5. Power BI semantic model

- Source: Gold tables (Direct Lake / Import).
- DAX measures: Total Orders, GMV (sum of price), AOV (GMV / orders),
  Late Delivery Rate, On-Time Delivery Rate (OTIF),
  Average Delivery Days, Average Review Score.
- RLS by region: a user sees only their region (customer_state).
- Report pages: (1) executive summary, (2) drilldown, (3) diagnostics.

## 6. ML workflow (late-delivery prediction)

- **Target:** is_late = 1 if delivered after the estimated date, else 0.
- **Prediction time:** order purchase time only. Features come only from
  information known at purchase: order details, customer history,
  seller history, product, freight, payment.
- **Forbidden as features:** actual delivery date, review score,
  review text — these happen after purchase (leakage).
- **Leakage audit:** a table listing every feature with
  "available at purchase time? Yes/No".
- **Models (in order):** majority-class baseline → seller-history
  heuristic → Logistic Regression → XGBoost → small neural net
  (PyTorch) for comparison.
- **Metric:** PR-AUC and F1 (late delivery is imbalanced, so accuracy
  is meaningless). Threshold tuned on business cost.
- **Explainability:** SHAP — top reasons an order is flagged risky.
- **Tracking:** MLflow — every run logged, best model registered.
- **Scoring:** batch scoring notebook writes predictions to a Gold
  prediction table; Power BI shows the risk.

## 7. GenAI workflow (review intelligence)

- **Input:** reviews that have text (~41% of reviews have a message;
  88% of titles are empty — that is real data, not an error).
- **Steps:** clean text → confirm Portuguese → sentiment baseline →
  embeddings (small local model) → semantic search → RAG summaries
  by seller with Gemini, grounded only on retrieved reviews →
  save summaries to Gold tables → show in Power BI.
- **Evaluation:** hand-check 20 summaries against the real reviews.
  Report grounding, relevance, factuality — and list the cases where
  the AI was wrong. The evaluation is what makes this serious.
- **Credit rules:** small sample first, cache embeddings and outputs,
  never send the same text twice.

## 8. Monitoring and optimization

- **Data quality:** Great Expectations on Silver + row-count check on
  every load. Late-data-drop test: add new rows, re-run the pipeline,
  record that it works.
- **Model:** batch scoring on each load; PR-AUC recorded per run.
- **Power BI:** before/after evidence — model size (VertiPaq Analyzer),
  query time (DAX Studio), BPA rules fixed (Tabular Editor).
  "Before" numbers are measured on Day 3, "after" on Day 7.

## 9. Tools

Fabric, Data Factory, PySpark/pandas, Power BI + DAX, Python,
scikit-learn, XGBoost, PyTorch, SHAP, MLflow, Gemini API, Git/GitHub,
Great Expectations, pytest.

## 10. Out of scope (honest limits)

- Batch only — no real-time streaming.
- Batch scoring only — no live model API in this assignment.
- Focused review summaries only — no full RAG chatbot.
