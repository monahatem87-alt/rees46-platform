select
    cast(sum(views + carts + purchases) as bigint)                        as events,
    cast(sum(purchases) as bigint)                                        as purchases,
    cast(sum(revenue_usd) as decimal(18,2))                               as revenue_usd,
    cast(sum(revenue_eur) as decimal(18,2))                               as revenue_eur,
    cast(sum(purchases) * 1.0 / nullif(sum(views), 0) as decimal(9,4))   as view_to_purchase,
    (select count_big(*) from {{ ref('dim_user') }})                      as users,
    (select count_big(*) from {{ ref('fct_sessions') }})                  as sessions
from {{ ref('agg_daily_product') }}
