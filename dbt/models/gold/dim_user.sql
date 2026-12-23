-- User dimension: one row per (sampled) user, with simple behaviour attributes.
select
    user_id,
    min(event_date)                                          as first_seen_date,
    max(event_date)                                          as last_seen_date,
    count(distinct user_session)                             as sessions,
    max(case when event_type = 'purchase' then 1 else 0 end) as is_buyer
from {{ ref('stg_events') }}
group by user_id
