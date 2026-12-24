{{ config(materialized='incremental', unique_key='user_session', incremental_strategy='delete+insert') }}
-- One row per session: how far the user got in the funnel and what was bought.
-- Answers "where do users drop off?" and "when do sessions convert?".
-- Daily run: only sessions with events that day are recomputed, from all their events,
-- so a session that crosses midnight is still one correct row.
select
    user_session,
    min(user_id)                                                    as user_id,
    min(event_ts)                                                   as session_start,
    max(event_ts)                                                   as session_end,
    datediff(second, min(event_ts), max(event_ts))                  as duration_sec,
    cast(convert(char(8), min(event_ts), 112) as int)               as date_key,
    datepart(hour, min(event_ts))                                   as start_hour,
    count(*)                                                        as events,
    sum(case when event_type = 'view' then 1 else 0 end)            as views,
    sum(case when event_type = 'cart' then 1 else 0 end)            as carts,
    sum(case when event_type = 'purchase' then 1 else 0 end)        as purchases,
    sum(case when event_type = 'purchase' then price_usd else 0 end) as revenue_usd,
    max(case when event_type = 'cart' then 1 else 0 end)            as reached_cart,
    max(case when event_type = 'purchase' then 1 else 0 end)        as converted
from {{ ref('fct_events') }}
where user_session is not null
{% if is_daily_run() %}
  and user_session in (
      select user_session from {{ ref('fct_events') }}
      where event_date = '{{ var("run_date") }}' and user_session is not null
  )
{% endif %}
group by user_session
