# Pipeline report: daily_elt

90 runs from 2026-01-01 to 2026-03-31: 90 succeeded, 0 failed.

## Tasks

| task | attempts | retried | failed | median ms | max ms |
|---|---|---|---|---|---|
| test_stg_payments | 90 | 0 | 0 | 98 | 185 |
| run_fct_orders | 90 | 0 | 0 | 49 | 89 |
| test_fct_orders | 90 | 0 | 0 | 50 | 72 |
| test_dim_customers | 90 | 0 | 0 | 40 | 52 |
| test_fct_daily_revenue | 90 | 0 | 0 | 33 | 50 |
| test_mart_customer_ltv | 90 | 0 | 0 | 29 | 46 |
| source_freshness | 90 | 0 | 0 | 25 | 42 |
| load_volume | 90 | 0 | 0 | 23 | 47 |
| test_mart_segment_revenue | 90 | 0 | 0 | 23 | 34 |
| run_mart_customer_ltv | 90 | 0 | 0 | 20 | 38 |
| run_mart_segment_revenue | 90 | 0 | 0 | 19 | 32 |
| extract_load_orders | 98 | 8 | 0 | 19 | 40 |
| extract_load_payments | 100 | 10 | 0 | 19 | 29 |
| run_fct_daily_revenue | 90 | 0 | 0 | 16 | 24 |
| run_dim_customers | 90 | 0 | 0 | 15 | 25 |
| extract_load_customers | 97 | 7 | 0 | 16 | 27 |
| reconcile_revenue | 90 | 0 | 0 | 13 | 23 |
| run_stg_payments | 90 | 0 | 0 | 12 | 22 |
| wait_for_source_export | 90 | 0 | 0 | 7 | 10 |

## SLA misses

None.

## Data volume

| source | rows loaded | loads | median/day | min | max |
|---|---|---|---|---|---|
| customers | 1,010 | 90 | 11.0 | 6 | 17 |
| orders | 15,243 | 90 | 168.0 | 53 | 230 |
| payments | 10,452 | 90 | 116.0 | 53 | 162 |

## Data quality

| check | status | count |
|---|---|---|
| tests / volume / reconciliation | pass | 3051 |
| freshness | pass | 270 |

Source age at the end of the latest interval: raw_customers 2.04h, raw_orders 1.05h, raw_payments 1.05h

## Models

| model | last batch | rows in last run |
|---|---|---|
| dim_customers | 270 | 15 |
| fct_daily_revenue | 270 | 9 |
| fct_orders | 270 | 169 |
| mart_customer_ltv | 270 | 902 |
| mart_segment_revenue | 270 | 9 |
