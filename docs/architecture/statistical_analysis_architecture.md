# Statistical Analysis Architecture

## Project

Olist Intelligent Commerce Analytics & AI Platform

## Phase

Phase 7 — Statistical Analysis and Hypothesis Testing

## Source

Microsoft Fabric Lakehouse: `LH_Olist_Commerce`

## Input tables

- `fact_orders`
- `fact_order_reviews`
- `fact_order_items`
- `dim_customer`
- `dim_product`
- `dim_date`

## Analytical output tables

- `analytics_order_review_delivery`
- `analytics_statistical_tests`
- `analytics_state_performance`
- `analytics_category_performance`
- `analytics_monthly_performance`
- `analytics_statistical_run_log`
- `analytics_statistical_validation`

## Analysis approach

The statistical analysis uses a one-row-per-order analytical dataset for delivery and review comparisons.

Review records are aggregated by order ID before joining to the order fact. This prevents multiple review records from multiplying order observations.

Only delivered orders with known delivery outcomes and valid review scores are included in the main delivery-versus-review analysis.

## Statistical methods

- Welch independent t-test
- Mann–Whitney U test
- Spearman rank correlation
- Chi-square test of independence (late vs low review, and across states)
- Cohen's d
- Rank-biserial correlation
- Cramér's V
- Holm multiple-testing correction

The significance level is 0.05. Holm correction covers five tests: Q1 Welch, Q1 Mann–Whitney, Q2 Spearman, Q3 chi-square, Q4 chi-square.

## Pipeline

`PL_Olist_Statistical_Analysis` runs the two notebooks in order: first `NB_Olist_Statistical_Analysis`, then `NB_Olist_Statistical_Validation` (only after the analysis succeeds). No recurring schedule — run it only when the analysis is refreshed or revised.

## Business analysis

The phase examines delivery and customer review relationships, state-level delivery performance, product category performance, and monthly marketplace trends.

## Data limitations

The analysis is observational. Statistical associations do not establish causation.

The dataset represents historical marketplace activity, not live transactions.

The order-level average review score is used when an order has multiple retained review records. This aggregation decision should be considered when interpreting results.
