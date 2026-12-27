select
    category_l1,
    cast(sum(views) as bigint)                                            as views,
    cast(sum(carts) as bigint)                                            as carts,
    cast(sum(purchases) as bigint)                                        as purchases,
    cast(sum(revenue_usd) as decimal(18,2))                               as revenue_usd,
    cast(sum(purchases) * 1.0 / nullif(sum(views), 0) as decimal(9,4))   as view_to_purchase,
    case when sum(carts) < sum(purchases) then 'yes' else 'no' end        as cart_data_incomplete
from {{ ref('agg_daily_category_funnel') }}
group by category_l1
