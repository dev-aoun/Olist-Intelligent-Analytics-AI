# Phase 7 — Statistical Analysis Report

## 1. Objective

The objective of Phase 7 is to conduct statistically defensible analysis using the Gold dimensional model created in Phase 5.

## 2. Implementation

Two Microsoft Fabric notebooks were created:

- `NB_Olist_Statistical_Analysis`
- `NB_Olist_Statistical_Validation`

## 3. Main research question

Is late delivery associated with lower customer review scores?

The analysis uses delivered orders with a known delivery outcome and at least one valid review.

Multiple review records for the same order are aggregated into an order-level average score.

## 4. Statistical methods

The following methods are used:

1. Welch independent t-test
2. Mann–Whitney U test
3. Spearman rank correlation
4. Chi-square independence test (late vs low review)
5. Chi-square independence test (late-delivery rate across states)

Effect sizes include Cohen's d, rank-biserial correlation, and Cramér's V.

Holm correction is applied to the five primary hypothesis tests.

## 5. Additional business analysis

- Delivery performance by Brazilian customer state
- Product category sales and item volume
- Monthly sales and order trends
- Average review score and low-review rate

## 6. Outputs

- `analytics_order_review_delivery`
- `analytics_statistical_tests`
- `analytics_state_performance`
- `analytics_category_performance`
- `analytics_monthly_performance`
- `analytics_statistical_run_log`
- `analytics_statistical_validation`

## 7. Results

Real results from the Fabric runs on 2026-12-06. Statistical run ID: `bf386d11-415f-4af1-af89-1c0c8bc86d62`. Validation run ID: `014356d1-3073-42fb-a960-57e19a10750d`.

### 7.1 Eligible sample

- Eligible orders: **95,824** (row count = distinct orders; 0 null delay days, 0 null review scores, 0 invalid late flags)
- Late orders: **7,661**
- On-time orders: **88,163**
- Order-level review summary rows: 98,673 (orders with at least one review record)

### 7.2 Descriptive comparison

| Group | Orders | Mean review score | Median | Std dev | Low-review rate (score ≤ 2) | Mean delay (days) | Median delay (days) |
|---|---|---|---|---|---|---|---|
| On-time | 88,163 | 4.29 | 5.0 | 1.15 | 9.19% | −13.71 | −13 |
| Late | 7,661 | 2.57 | 2.0 | 1.66 | 53.99% | +8.76 | +5 |

Mean difference (late − on-time): **−1.73 stars**, 95% CI **(−1.77, −1.69)**.

### 7.3 Hypothesis tests (all 5 significant after Holm correction, α = 0.05)

p-values are shown as 0.0 in the notebook output, which means p < 0.0001 (below reporting precision).

| Test | Research question | Statistic | Raw p | Adjusted p | Effect size |
|---|---|---|---|---|---|
| Welch independent t-test | Do mean review scores differ between late and on-time orders? | t = −89.38, df = 8,308.14 | 0.0 | 0.0 | Cohen's d = −1.45 (very large) |
| Mann–Whitney U | Do review score distributions differ? | U = 150,680,825.5 | 0.0 | 0.0 | Rank-biserial = −0.55 |
| Spearman correlation | Is delivery delay associated with review score? | rho = −0.176 | 0.0 | 0.0 | rho = −0.176 (weak) |
| Chi-square (low review) | Is late status associated with low-review status? | chi2 = 12,700.55, df = 1 | 0.0 | 0.0 | Cramér's V = 0.364 |
| Chi-square (states) | Do late-delivery rates differ across states? | chi2 = 1,564.11, df = 23 | 0.0 | 0.0 | Cramér's V = 0.128 (small) |

Q3 contingency table: on-time — not-low 80,063 / low 8,100; late — not-low 3,525 / low 4,136.
Q4: 24 states with 100+ eligible orders, 95,637 orders included.

### 7.4 State findings (`analytics_state_performance`, 27 rows)

Highest late-delivery rates: **AL 23.9%** (397 delivered orders), **PI 16.0%** (476), **CE 15.3%** (1,279), **SE 15.2%** (335), **BA 14.0%** (3,256). Largest state **SP** has 40,494 delivered orders at 5.9% late. The state effect is real but small (Cramér's V = 0.128): state matters, but it is not the main driver of late delivery.

### 7.5 Category findings (`analytics_category_performance`, 72 categories)

Top categories by item sales: **health_beauty R$1,258,681** (9,670 items), **watches_gifts R$1,205,006** (5,991), **bed_bath_table R$1,036,989** (11,115), sports_leisure R$988,049, computers_accessories R$911,954.

### 7.6 Monthly findings (`analytics_monthly_performance`, 25 months)

Peak month **Nov 2017: 7,544 orders, R$1,010,271** item sales. Highest late rate **Mar 2018: 21.4%** (1,496 late of 7,003 delivered), followed by Feb 2018 at 16.0%. Sep–Oct 2018 are flagged `is_partial_month = 1` (data ends 17 Oct 2018).

### 7.7 Run log and validation

Run log (`analytics_statistical_run_log`): all 5 tables SUCCESS — `analytics_order_review_delivery` 95,824 rows / 11 columns; `analytics_statistical_tests` 5 rows / 14 columns; `analytics_state_performance` 27 rows / 10 columns; `analytics_category_performance` 72 rows / 8 columns; `analytics_monthly_performance` 25 rows / 9 columns.

Validation (`analytics_statistical_validation`): **12/12 checks PASS**, 0 FAIL.

## 8. Interpretation and limitations

The results describe associations in historical observational data. They do not prove that delivery delays cause lower review scores.

The analysis uses an order-level average when multiple review records exist for an order. Findings should be interpreted with this aggregation rule in mind.

## 9. Conclusion

Late delivery is strongly associated with lower review scores. Late orders average 2.57 stars against 4.29 for on-time orders — a gap of 1.73 stars with a very large effect (Cohen's d = −1.45) — and 54% of late orders get a low review (score ≤ 2) against 9% of on-time orders. All five hypothesis tests are significant after Holm correction.

Two honest limits matter for the viva. First, the Spearman correlation between delay days and review score is weak (−0.176): the number of delay days alone explains little; the late vs on-time split matters most. That is why the Phase 8 ML model must use more features than delay days. Second, the state effect is small (Cramér's V = 0.128): states differ, but state is not the main driver. The results describe associations in historical observational data and do not prove that delays cause lower scores.
