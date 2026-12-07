# Silver Data Dictionary

**Project:** Olist Intelligent E-Commerce Analytics & Predictive Delivery Risk Platform
**Layer:** Silver (cleaned, standardized, validated)
**Lakehouse:** LH_Olist_Commerce
**Status:** DRAFT — row counts and quality numbers to be filled from the actual run.

## Silver tables

| Silver Table | Grain / Key | Main Transformations |
|---|---|---|
| silver_customers | customer_id | Text, ZIP and state standardization |
| silver_geolocation | ZIP/location record | Coordinate conversion and validation |
| silver_order_items | order_id + order_item_id | Numeric and timestamp conversion |
| silver_order_payments | order_id + payment_sequential | Payment type and amount standardization |
| silver_order_reviews | Source review record | Score conversion and repeated-ID flags |
| silver_orders | order_id | Timestamp conversion and delivery metrics |
| silver_products | product_id | Numeric conversion and category handling |
| silver_sellers | seller_id | ZIP, city and state standardization |
| silver_category_translation | product_category_name | Category text standardization |

## Column rules by table

### silver_customers
- `customer_id`, `customer_unique_id` — trimmed text.
- `customer_zip_code_prefix` — text, left-padded to 5 digits (`"123"` → `"00123"`). Kept as text because a leading zero matters.
- `customer_city` — trimmed, repeated spaces collapsed, title case. Names are not translated or guessed.
- `customer_state` — upper case.
- `dq_missing_customer_id` (CRITICAL if any), `dq_missing_customer_unique_id`, `dq_invalid_zip`, `dq_duplicate_customer_id` — flags only, rows kept.

### silver_geolocation
- `geolocation_zip_code_prefix` — text, left-padded to 5 digits.
- `geolocation_lat`, `geolocation_lng` — `double`.
- `geolocation_city` — same city rule as customers. `geolocation_state` — upper case.
- `dq_invalid_latitude` (null or outside −90…90), `dq_invalid_longitude` (null or outside −180…180), `dq_missing_zip`.
- Many rows per ZIP prefix are kept. Only exact duplicates are removed.

### silver_order_items
- `order_id`, `product_id`, `seller_id` — trimmed text.
- `order_item_id` — `int`.
- `shipping_limit_date` — `timestamp`.
- `price`, `freight_value` — `decimal(18,2)`.
- `dq_invalid_item_key` (CRITICAL if any), `dq_negative_price`, `dq_negative_freight`, `dq_missing_price`, `dq_missing_product_id`, `dq_missing_seller_id`.

### silver_order_payments
- `order_id` — trimmed text. `payment_sequential`, `payment_installments` — `int`.
- `payment_type` — upper case.
- `payment_value` — `decimal(18,2)`.
- `dq_invalid_payment_key` (CRITICAL if any), `dq_negative_payment`, `dq_missing_payment_value`, `dq_invalid_installments` (null or ≤ 0).

### silver_order_reviews
- `review_id`, `order_id` — trimmed text.
- `review_score` — `int` (valid range 1–5).
- `review_comment_title`, `review_comment_message` — trimmed text; empty becomes null. Most review text is empty in the source — that is normal, not an error.
- `review_creation_date`, `review_answer_timestamp` — `timestamp`.
- `dq_missing_review_id`, `dq_missing_order_id`, `dq_invalid_score`, `dq_answer_before_creation`, `dq_duplicate_review_id`, `dq_review_id_count`.
- The review table is **not** assumed to have `review_id` as a unique key. Grain is the source review record.

### silver_orders
- `order_id`, `customer_id` — trimmed text.
- `order_status` — lower case.
- `order_purchase_timestamp`, `order_approved_at`, `order_delivered_carrier_date`, `order_delivered_customer_date`, `order_estimated_delivery_date` — `timestamp`.
- Derived: `delivery_days` (delivered − purchase), `estimated_days` (estimated − purchase), `delay_days` (delivered − estimated), all in whole days, null when a date is missing.
- `late_delivery_flag` — true when delivered after estimated, false when on time, **null** when either date is missing. Undelivered orders are never called "on time".
- `dq_missing_order_id` (CRITICAL if any), `dq_missing_customer_id`, `dq_carrier_before_purchase`, `dq_delivered_before_carrier`, `dq_missing_estimated_with_delivery`.

### silver_products
- `product_id`, `product_category_name` — trimmed text.
- `product_name_lenght`, `product_description_lenght`, `product_photos_qty`, `product_weight_g`, `product_length_cm`, `product_height_cm`, `product_width_cm` — `int`. (The source spells it `lenght`; the spelling is kept so Bronze and Silver match.)
- `product_category_name_clean` — lower case category, or `"unknown"` when the category is missing. The original `product_category_name` is kept unchanged, including nulls.
- `dq_missing_product_id` (CRITICAL if any), `dq_missing_category`, `dq_missing_name`, `dq_missing_description`, `dq_missing_photos`, `dq_product_incomplete` (category + name + description + photos all missing), `dq_invalid_weight`, `dq_invalid_dimensions`.

### silver_sellers
- `seller_id` — trimmed text.
- `seller_zip_code_prefix` — text, left-padded to 5 digits.
- `seller_city` — same city rule. `seller_state` — upper case.
- `dq_missing_seller_id` (CRITICAL if any), `dq_invalid_zip`.

### silver_category_translation
- `product_category_name` — trimmed text.
- `product_category_name_english` — lower case trimmed text.
- `dq_missing_category_name` (CRITICAL if any), `dq_missing_english_category`.

## Technical columns (every Silver table)

| Column | Type | Meaning |
|---|---|---|
| silver_run_id | string | Which transformation run created the row (UUID, one per run) |
| silver_processed_at | timestamp | When the run happened (UTC, fixed for the whole run) |
| silver_record_hash | string | MD5 of the data columns, computed before metadata was added — identical data rows share a hash |

Bronze lineage columns (`source_file`, `ingestion_timestamp`, `ingestion_batch_id`) are **not** carried into Silver. Silver has its own metadata above.

## Quality columns

Table-specific `dq_` columns identify missing identifiers,
invalid values, duplicate keys and chronology anomalies.
A `dq_` value of true means "this row has this problem".
Rows are flagged, never deleted for having a flag.

Severity in `silver_data_quality_results`:

- **CRITICAL** — a missing key ID (the table cannot be trusted for that key). A CRITICAL failure blocks Phase 4.
- **WARNING** — a real finding to review and document. It does not block the run.

## Important

- The review table is not assumed to have `review_id` as a unique key.
- Geolocation is not assumed to have one record per ZIP prefix.
- ZIP codes stay text. Prices and weights become numbers.
- `late_delivery_flag` is null, not false, when a date is missing.
- No post-delivery information is used as an ML feature here.

## Actual row counts

Verified from the real Fabric run on 2026-12-03, run ID `58b1bf40-3054-4fc7-8add-0cd595344355` (pipeline run rebuilt the same counts).

| Silver table | Bronze rows | Silver rows | Removed |
|---|---:|---:|---:|
| silver_customers | 99,441 | 99,441 | 0 |
| silver_geolocation | 1,000,163 | 738,332 | 261,831 |
| silver_order_items | 112,650 | 112,650 | 0 |
| silver_order_payments | 103,886 | 103,886 | 0 |
| silver_order_reviews | 99,224 | 99,224 | 0 |
| silver_orders | 99,441 | 99,441 | 0 |
| silver_products | 32,951 | 32,951 | 0 |
| silver_sellers | 3,095 | 3,095 | 0 |
| silver_category_translation | 71 | 71 | 0 |

Verified from the real Fabric run on 2026-12-03, run ID `58b1bf40-3054-4fc7-8add-0cd595344355`.
