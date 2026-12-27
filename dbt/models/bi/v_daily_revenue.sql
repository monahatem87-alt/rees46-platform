select
    d.full_date,
    d.day_name,
    cast(sum(a.views) as bigint)                                          as views,
    cast(sum(a.purchases) as bigint)                                      as purchases,
    cast(sum(a.revenue_usd) as decimal(18,2))                             as revenue_usd
from {{ ref('agg_daily_product') }} a
join {{ ref('dim_date') }} d on d.date_key = a.date_key
group by d.full_date, d.day_name
