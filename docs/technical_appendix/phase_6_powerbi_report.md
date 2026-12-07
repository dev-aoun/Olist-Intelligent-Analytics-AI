# Phase 6 — Power BI Report (Technical Appendix)

## Report

- **Report name:** RPT_Olist_Intelligent_Analytics
- **Semantic model:** SM_Olist_Intelligent_Analytics (Direct Lake, Fabric workspace Olist-Intelligent-Analytics-AI)
- **Pages:** 3 — 01 Executive Overview, 02 Sales and Operations, 03 Customer and Quality
- **Built:** 2026-12-05 in the Fabric web editor and Power BI Desktop

## Page 1 — 01 Executive Overview

4 KPI cards (Total Sales $13.59M, Total Orders 99K, Late Delivery Rate 8.11%, Average Order Value $136.68), Total Sales line chart by Year-Month, Total Orders donut by order_status (delivered 97.02%), Total Sales column chart by customer_region (Southeast ~R$9M, South ~R$2M, Northeast ~R$1.5M, Central-West ~R$0.8M, North ~R$0.4M), Total Orders bar chart by year (2018 ~54K, 2017 ~45K, 2016 tiny), and 3 slicers (year range 2016–2020, customer_region list, order_status list).

## Page 2 — 02 Sales and Operations

3 KPI cards (Items Sold 112,650; Average Delivery Days 12.56; On-Time Delivery Rate 91.89%), monthly orders line chart (drops to near zero in Sep–Oct 2018 — correct, data ends 17 Oct 2018), payment donut (CREDIT_CARD 78.34%, BOLETO 17.92%), Top 10 product categories bar (top is health_beauty $1,269,163.35; bed_bath_table is 2nd at $1,036,985.68), Late Delivery Rate by customer_state (AL highest ~22%; Northeast states on top), Item Sales by seller_state (SP ~$10M, far longest), and a product detail table (product_category_name_english, Items Sold, Item Sales; total 112,650 / $13,591,643.70).

## Page 3 — 03 Customer and Quality

3 KPI cards (Total Review Records 99,224; Average Review Score 4.09; Low Review Rate ~14%), review score distribution column chart (5-star tallest ~60K), Average Review Score by region bar (South highest ~4.15, Northeast lowest ~3.9), Low Review Rate by customer_state bar (AL highest ~22%), delay-vs-review combo chart (X-axis customer_region, column Average Delivery Delay Days, line Average Review Score), and a review detail table (order_id, review_score, customer_state, review date; total 405,471 sum of scores = avg 4.09 × 99,224; review_score is set to "Don't summarize" so it shows the score, not a sum).

**Combo chart reading:** delay days are negative (early delivery). The most-early regions (North ~-14, Northeast ~-13) have the lowest review scores (~3.85); Southeast (~-11.5) has a higher score (~4.03). Early delivery alone does not mean a good review. Score differences are small (3.85–4.05); the real test is Phase 7 statistics.

## Row-Level Security

5 roles on dim_customer[customer_state] (Direct Lake cannot filter on the calculated customer_region column). See `powerbi_semantic_model.md` for the state lists.

**Test status (2026-12-05):** Runtime test could not be run. Fabric "Test as role" fails with "Not supported — Test as role does not work with Single Sign-On (SSO)". Desktop "View as" is disabled for the Direct Lake live connection. RLS was verified by inspecting the role definitions: RLS_North shows the 7 North states, RLS_Northeast shows the 9 Northeast states, both correct. No North-only Total Sales was obtained.

## Optimization evidence (2026-12-05)

### Tabular Editor Best Practice Analyzer (BPA)

- **Before:** 160 issues across 9 rules.
- **After:** All cleared (fixed or ignored with a reason).
- **Fixed:** "Do not summarize numeric columns" (22 columns set to Summarize By = None); "Set IsAvailableInMdx to false" for non-attribute columns; format strings for visible numeric columns and measures; descriptions added for tables and measures.
- **Ignored (documented):** 67 visible column descriptions — low priority, not fixed. Compatibility level rule — controlled by Fabric, not changed.
- Tabular Editor 3 v28.0.0 connected directly to Fabric via the XMLA endpoint (local Desktop connection failed — no local database for a Direct Lake live connection).

### Performance Analyzer (query times, ms)

Before (2026-12-05 22:08 PKT) vs After (2026-12-05 22:51 PKT, warm cache). Full table in `performance_comparison.csv`.

| Visual | Before (ms) | After (ms) |
|---|---|---|
| Total Orders by order_status | 912 | 270 |
| Total Sales by customer_region | 709 | 418 |
| Slicer (slowest) | 959 | 434 |
| Total Orders by year | 863 | 291 |
| Total Sales by Year-Month | 449 | 323 |
| Card (slowest) | 898 | 355 |
| Text box | 125 | 125 |

Note: an intermediate "after" run at 22:49 PKT showed 3–4s per visual because the Direct Lake cache was cold after a ~40 minute gap. The 22:51 PKT re-run (warm cache) is the reported after. The improvement is a combination of the BPA fixes (notably "Do not summarize" reducing unnecessary work) and the warm Direct Lake cache.

### Model size

- **Total Size: 33.63 MB** (Tabular Editor VertiPaq Analyzer, 2026-12-05). Tables: 9. Columns: 111. Compatibility level: 1705.
- The BPA fixes were metadata only (descriptions, format strings), so the size did not materially change before vs after.

## Evidence screenshots (12)

01_semantic_model, 02_relationship_model, 03_measures, 04_rls_roles, 05_rls_test_north, 06_rls_test_southeast, 07_executive_overview, 08_sales_operations, 09_customer_quality, 10_performance_analyzer_before, 11_performance_analyzer_after, 12_published_report.

Note: 05 and 06 are the RLS role-definition screenshots (not runtime test screenshots) because the runtime test is blocked by SSO (see RLS section above). The SSO "Not supported" error screenshot is kept with them as the reason.

## Known limitations and data issues

- Seller and product tables are NOT independently restricted by RLS (filter flows only through customer relationships).
- 7,827 orders carry late_delivery_flag = 1 but only 7,826 are delivered-late.
- review_id is not unique (1,603 duplicates); the report uses review_record_key.
- 610 products missing category/name/description/photos. 189 impossible timestamps.
- Year slicer shows 2019–2020 with no orders (data ends 17 Oct 2018).
- The report was themed three times by direct PBIX editing (executive, redesigned, dark); the user closed that thread ("leave it now") and views the original report.
