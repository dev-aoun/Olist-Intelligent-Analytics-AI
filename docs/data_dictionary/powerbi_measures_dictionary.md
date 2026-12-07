# Power BI Measures Dictionary — SM_Olist_Intelligent_Analytics

All 43 measures live in the `_Measures` table. Money is in BRL (R$). Check values are from the Gold audit on 2026-12-05.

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

## Rules

- `late_delivery_flag` is Integer. Always use `= 1` / `= 0`. Never TRUE()/FALSE().
- Money in fact_orders is `order_item_value`, `order_freight_value`, `order_payment_value`. The names `item_value`, `freight_value`, `payment_value` do not exist in fact_orders.
- Delay is `delay_days`, not `delivery_delay_days`.
- There is no `item_quantity` column. One row in fact_order_items is one item sold. Use COUNTROWS.
- There is no `review_count` column. One row in fact_order_reviews is one review record. Use COUNTROWS.
- Currency is BRL (R$). Never label it PKR or USD.
