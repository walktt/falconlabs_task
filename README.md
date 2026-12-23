# Ad network pipeline: current state

PySpark, parquet; `05_ml_mart` needs the `holidays` package and internet access. Run notebooks in order: `02_staging` -> `03_dimensions` -> `04_facts` -> `05_ml_mart`.
Every step is idempotent: re-running a day gives the same result. Paths: `dataset/` (input), `warehouse/stg`, `warehouse/dwh`.
Due to large task size I am not able to complete it in time. 

## 02_staging: raw layer

Path: `warehouse/stg/<table>/dt=YYYY-MM-DD/`. One partition per delivered day (`dt` = folder date, i.e. arrival date). Loaded as is, with explicit schemas, nothing fixed.
Missing day is not handled, but noticed.

- 15 tables: `requests`, `impressions`, `clicks`, `postbacks`, `orders`, 8 dimension snapshots (`publisher`, `site`, `placement`, `platform`, `category`, `banner`, `campaign`, `advertiser`), `site_enrichment`, `campaign_enrichment`.
- Dimension and enrichment tables are full daily snapshots (one copy per day, kept).
- `requests.data` (nested JSON) is stored as one string; parsed in `fact_request`.
- Before loading a day, file sha256 is checked against `manifest.json`; a mismatch stops the load. 
- Broken source rows (e.g. truncated JSON lines in `requests`) are kept in column `_corrupt_record`, other fields are null. Downstream steps skip them.
- Re-loading a day overwrites only its own partition (dynamic partition overwrite).

## 03_dimensions: `warehouse/dwh/dim_placement`, `dim_banner`

History of versions (SCD2) built from the daily snapshots up to the given day. A new row appears on the first snapshot day where any attribute changed. `valid_from` = first snapshot day with this version, `valid_to` = `valid_from` of the next version (null = current). Join a fact by `valid_from <= event_date < valid_to`. Tables are rebuilt fully on each run. Joins go from child to parent (left join): a missing parent gives null columns, the row is kept. If an id is duplicated inside one snapshot, the row with the latest `updated_at` is used.

**dim_placement** (placement -> site -> publisher). Grain: one version of a placement with its site and publisher. Key: `(placement_id, valid_from)`.
`placement_id`, `valid_from`, `valid_to`, `placement_name`, `placement_type`, `template`, `is_test_mode`, `surface_type`, `user_initiated`, `site_id`, `site_name`, `domain`, `site_status`, `site_ads_enabled`, `category_id`, `order_volume`, `average_order`, `publisher_id`, `publisher_name`, `publisher_status`, `publisher_ads_enabled`, `seller`, `rev_share_percentage`, `platform_id`.

**dim_banner** (banner -> campaign -> advertiser). Grain: one version of a banner with its campaign and advertiser. Key: `(banner_id, valid_from)`.
`banner_id`, `valid_from`, `valid_to`, `banner_name`, `title`, `banner_weight`, `is_active`, `banner_type`, `campaign_id`, `campaign_name`, `campaign_weight`, `priority`, `cpa`, `cpa_source`, `advertiser_id`, `advertiser_name`, `payout`.

## 04_facts: `warehouse/dwh/fact_request`, `fact_impression`

Partitioned by event date (UTC `created_at`), not by arrival date. On day `D` only affected partitions are rebuilt: the days of rows that arrived in `D`, and the days of impressions that received late clicks or postbacks in `D`. Duplicates are removed by id (earliest row kept). Corrupt rows are skipped.

**fact_request**. Grain: one request. Key: `request_id`. Partition: `request_date`.
`request_id`, `created_at`, `placement_id`, `customer_id`, `session_id`, `user_agent`, `city`, `state`, `country`, `has_preview`, `order_id`, `order_amount` (in order currency, not USD yet), `order_currency`, `order_country`, `order_province`, `order_language`, `has_partner_offer`, `offer_count`, `is_gdpr_user`, `template`, `pub_sub1`, `pub_sub2`, `request_date`.

**fact_impression**. Grain: one shown slot. Key: `fid` (base64url of `request_id:position`). Partition: `impression_date` (date of the first impression row). Several raw impression rows per `fid` (re-renders) are collapsed into one, the earliest is kept.
`fid`, `request_id`, `position`, `impression_at`, `n_impression_rows`, `placement_id`, `banner_id`, `placement_valid_from`, `banner_valid_from` (version of the dimension valid on `impression_date`, null if none), `is_click`, `n_clicks`, `first_click_at`, `is_conversion` (any postback), `n_postbacks`, `first_postback_at`, `revenue_usd` (sum), `impression_date`.

## 05_ml_mart: `warehouse/mart/ml_training`

I had to create a large prompt for AI, but due to time not able to do full check if this part.
ML training table for `run_date` from `config.json`. Grain: one shown slot (`fid`). Partition: `impression_date`. Rebuilt fully on each run. Needs `04_facts` run for every day up to `run_date`.

- Labels: `is_click`, `is_conversion`.
- Features: request context (order amount in USD), device type, OS and browser from `user_agent`, placement and banner attributes, site and campaign enrichment, time and holiday flags, publisher shows and conversion rate over the previous 7 and 28 days.
- External data, loaded by code into `warehouse/ref`: exchange rates (frankfurter.dev), holidays (`holidays` package).
- No leakage: history uses only conversions reported before the request day; the exchange rate is from before that day. Dimension attributes are snapshot values, so this is not a leakage-free historical backtest.
