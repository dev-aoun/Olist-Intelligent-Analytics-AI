# Power BI Semantic Model — SM_Olist_Intelligent_Analytics

## Overview

- **Model name:** SM_Olist_Intelligent_Analytics
- **Workspace:** Olist-Intelligent-Analytics-AI (Fabric)
- **Storage mode:** Direct Lake
- **Source:** Gold tables in Fabric Lakehouse LH_Olist_Commerce
- **Tables:** 9 (8 Gold tables + _Measures)
- **Columns:** 111
- **Model size:** 33.63 MB (Tabular Editor VertiPaq Analyzer, 2026-12-05)
- **Compatibility level:** 1705

## Tables

| Table | Rows | Grain |
|---|---|---|
| dim_customer | 99,441 | One row per customer record |
| dim_seller | 3,095 | One row per seller |
| dim_product | 32,951 | One row per product |
| dim_date | 1,315 | One row per calendar date, 2016-09-04 to 2020-04-09 |
| fact_orders | 99,441 | One row per order_id |
| fact_order_items | 112,650 | One row per order_id + order_item_id |
| fact_order_payments | 103,886 | One row per order_id + payment_sequential |
| fact_order_reviews | 99,224 | One row per distinct review record (key = review_record_key = silver_record_hash; review_id is NOT unique) |
| _Measures | 1 | Holds all DAX measures (created as `_Measures = ROW("Placeholder", 1)`; `Measures` is a reserved name) |

## Relationships (16 total)

All one-to-many, single cross-filter direction, dimension on the one side. No fact-to-fact relationships.

**Active (10):**
- dim_customer[customer_key] → fact_orders, fact_order_items, fact_order_payments, fact_order_reviews
- dim_seller[seller_key] → fact_order_items
- dim_product[product_key] → fact_order_items
- dim_date[date_key] → fact_orders[purchase_date_key], fact_order_items[purchase_date_key], fact_order_payments[purchase_date_key], fact_order_reviews[review_creation_date_key]

**Inactive (6):**
- dim_date[date_key] → fact_orders[approval_date_key], fact_orders[carrier_date_key], fact_orders[delivery_date_key], fact_orders[estimated_delivery_date_key], fact_order_items[shipping_limit_date_key], fact_order_reviews[review_answer_date_key]

Inactive relationships are used by measures with USERELATIONSHIP (Orders by Delivery Date, Orders by Approval Date, Reviews by Answer Date).

## Calculated columns

- **dim_customer[customer_region]** — SWITCH on customer_state: North (AC, AP, AM, PA, RO, RR, TO), Northeast (AL, BA, CE, MA, PB, PE, PI, RN, SE), Central-West (DF, GO, MT, MS), Southeast (ES, MG, RJ, SP), South (PR, RS, SC), Unknown.
- **dim_date[Year-Month]** — `FORMAT(calendar_date, "yyyy-MM")`.
- **dim_date[YearMonthNum]** — `year * 100 + month`. Year-Month is sorted by YearMonthNum.

**dim_date is marked as the date table** (on calendar_date).

## Hidden columns

Technical columns are hidden from report view: all surrogate keys, gold_run_id, gold_processed_at, fact date keys, review_record_key, and the _Measures Placeholder column.

## Measures

43 measures live in _Measures. See `powerbi_measures_dictionary.md` for the full list. Key check values (audit 2026-12-05): Total Sales 13,591,643.70 BRL; Total Freight 2,251,909.54 BRL; Total Payment Value 16,008,872.12 BRL; Delivered Orders 96,478; Late Delivered Orders 7,826; Late Delivery Rate 8.11%; Average Delivery Days 12.56; Average Delivery Delay Days -11.88; Average Review Score 4.09. Both Reconciliation measures must return 0.

## Row-Level Security (5 roles)

Direct Lake RLS cannot reference a calculated column, so the roles filter on the physical column `dim_customer[customer_state]` (via the DAX editor), listing each region's states. The filter flows to facts through the customer relationships. Seller and product tables are NOT independently restricted — documented limitation.

- RLS_North: customer_state IN {"AC", "AP", "AM", "PA", "RO", "RR", "TO"}
- RLS_Northeast: IN {"AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"}
- RLS_Central_West: IN {"DF", "GO", "MT", "MS"}
- RLS_Southeast: IN {"ES", "MG", "RJ", "SP"}
- RLS_South: IN {"PR", "RS", "SC"}

**Test status (2026-12-05):** Runtime test could not be run. Fabric "Test as role" fails with "Not supported — Test as role does not work with Single Sign-On (SSO)". Power BI Desktop "View as" is disabled (greyed out) for the Direct Lake live connection. RLS was therefore verified by inspecting the role definitions in Manage Roles: RLS_North shows the 7 North states and RLS_Northeast shows the 9 Northeast states, both correct. No North-only Total Sales was obtained. Textbook fix (physical customer_region column in Gold + RLS on it) is deferred unless time allows.

## Data notes

- `late_delivery_flag` is Integer (1 = late, 0 = on-time, null = undelivered). DAX uses `= 1` / `= 0`, never TRUE()/FALSE().
- 7,827 orders carry late_delivery_flag = 1 but only 7,826 are delivered-late (1 flagged order is not in delivered status). Late rate 8.11% is unaffected.
- review_id is not unique (1,603 duplicate ids). The report uses review_record_key.
- 610 products are missing category/name/description/photos. 189 impossible timestamps (166 carrier-before-purchase, 23 delivered-before-carrier).
- Data ends 17 Oct 2018. Year slicer shows 2019–2020 but there are no orders in those years.
