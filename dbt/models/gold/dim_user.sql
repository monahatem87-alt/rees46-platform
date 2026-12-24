{{ config(materialized='incremental', unique_key='user_id', incremental_strategy='delete+insert') }}
-- User dimension: one row per (sampled) user, with simple behaviour attributes.
-- Daily run: only the users active that day are recomputed (from all their events).
select
    user_id,
    min(event_date)                                          as first_seen_date,
    max(event_date)                                          as last_seen_date,
    count(distinct user_session)                             as sessions,
    max(case when event_type = 'purchase' then 1 else 0 end) as is_buyer
from {{ ref('fct_events') }}
{% if is_daily_run() %}
where user_id in (select user_id from {{ ref('fct_events') }} where event_date = '{{ var("run_date") }}')
{% endif %}
group by user_id
