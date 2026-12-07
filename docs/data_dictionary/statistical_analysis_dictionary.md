# Statistical Analysis Data Dictionary

## analytics_order_review_delivery

| Column | Meaning |
| ------ | ------- |
| order_id | Unique order identifier |
| customer_key | Customer dimension key |
| customer_state | Customer state (from dim_customer) |
| order_status | Order status |
| delay_days | Actual delivery delay relative to estimate (negative = early) |
| late_delivery_flag | Late-delivery indicator (1 = late, 0 = on-time) |
| average_review_score | Average valid review score per order |
| review_record_count | Number of valid review records per order |
| is_low_review | Indicator for average review score at or below 2 |
| statistical_run_id | Statistical execution identifier |
| statistical_processed_at | Processing timestamp |

## analytics_statistical_tests

| Column | Meaning |
| ------ | ------- |
| test_name | Statistical test name |
| research_question | Business question |
| null_hypothesis | Null hypothesis description |
| test_statistic | Calculated test statistic |
| raw_p_value | Original p-value |
| adjusted_p_value | Holm-adjusted p-value |
| effect_size | Calculated effect size |
| effect_size_name | Effect size method |
| confidence_interval_lower | Lower confidence limit, when calculated |
| confidence_interval_upper | Upper confidence limit, when calculated |
| sample_size | Number of observations |
| significance_level | Selected alpha |
| reject_null_hypothesis | Decision after adjustment |
| statistical_run_id | Statistical execution identifier |

## analytics_state_performance

Contains delivered order volume, late order count, late-delivery rate, average delivery delay, average review score, and low-review rate by customer state.

## analytics_category_performance

Contains item counts, distinct order counts, product item sales, freight value, and average item price by product category.

## analytics_monthly_performance

Contains order volume, item sales, late-delivered orders, delivered orders, and late-delivery rate by purchase month. `is_partial_month` flags Sep–Oct 2018 (data ends 17 Oct 2018) so they are not read as complete months.

## analytics_statistical_run_log

Records output table names, row counts, column counts, execution IDs, timestamps, and execution status.

## analytics_statistical_validation

Records validation check names, PASS/FAIL status, validation run IDs, and timestamps.

## Interpretation

- A p-value below 0.05 after Holm adjustment indicates evidence against the relevant null hypothesis under the test assumptions.
- Effect sizes describe the magnitude of an observed difference or association.
- Statistical significance does not automatically imply business importance.
- Association does not establish causation.
