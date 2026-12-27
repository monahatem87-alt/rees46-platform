{{ config(materialized='incremental', unique_key='date_key', incremental_strategy='delete+insert') }}
-- Events and revenue per day, hour (UTC) and event type (dashboard: when do people buy?).
-- Daily run: only the run's day is recomputed.
select
    date_key,
    event_hour,
    event_type,
    count(*)                                                         as events,
    sum(case when event_type = 'purchase' then price_usd else 0 end) as revenue_usd,
    count(distinct user_id)                                          as users
from {{ ref('fct_events') }}
{% if is_daily_run() %}
where event_date = '{{ var("run_date") }}'
{% endif %}
group by date_key, event_hour, event_type
