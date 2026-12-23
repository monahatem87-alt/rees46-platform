{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook="{{ delete_run_date('event_date') }}"
) }}
-- Fact table, grain: one row per event. Loaded one day per Airflow run.
-- Prices in USD (source) plus EUR and GBP using that day's ECB rate.
select
    e.event_id,
    e.date_key,
    e.event_date,
    e.event_ts,
    e.event_hour,
    e.event_type,
    e.product_id,
    e.user_id,
    e.user_session,
    e.price_usd,
    cast(e.price_usd * fx.usd_to_eur as decimal(12,2)) as price_eur,
    cast(e.price_usd * fx.usd_to_gbp as decimal(12,2)) as price_gbp
from {{ ref('stg_events') }} e
left join {{ ref('stg_fx_rates') }} fx on fx.rate_date = e.event_date
where 1 = 1
  {{ run_date_filter('e.event_date') }}
