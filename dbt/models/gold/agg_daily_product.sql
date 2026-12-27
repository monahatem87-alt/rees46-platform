{{ config(materialized='incremental', unique_key='date_key', incremental_strategy='delete+insert') }}
-- Daily numbers per product (dashboard: revenue drivers and missed demand).
-- Daily run: only the run's day is recomputed.
select
    date_key,
    product_id,
    sum(case when event_type = 'view' then 1 else 0 end)                 as views,
    sum(case when event_type = 'cart' then 1 else 0 end)                 as carts,
    sum(case when event_type = 'purchase' then 1 else 0 end)             as purchases,
    sum(case when event_type = 'purchase' then price_usd else 0 end)     as revenue_usd,
    sum(case when event_type = 'purchase' then price_eur else 0 end)     as revenue_eur,
    count(distinct user_id)                                              as users
from {{ ref('fct_events') }}
{% if is_daily_run() %}
where event_date = '{{ var("run_date") }}'
{% endif %}
group by date_key, product_id
