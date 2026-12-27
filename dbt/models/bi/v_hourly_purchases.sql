select
    d.day_of_week,
    left(d.day_name, 3)                                                   as day_name,
    h.event_hour,
    cast(sum(h.events) as bigint)                                         as purchases,
    cast(sum(h.revenue_usd) as decimal(18,2))                             as revenue_usd
from {{ ref('agg_hourly_activity') }} h
join {{ ref('dim_date') }} d on d.date_key = h.date_key
where h.event_type = 'purchase'
group by d.day_of_week, left(d.day_name, 3), h.event_hour
