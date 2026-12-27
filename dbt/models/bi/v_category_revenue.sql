-- top 15 categories (level 1 / level 2) by revenue
select category_l1, category, purchases, revenue_usd, revenue_rank
from (
    select
        p.category_l1,
        p.category_l1 + ' / ' + p.category_l2                             as category,
        cast(sum(a.purchases) as bigint)                                  as purchases,
        cast(sum(a.revenue_usd) as decimal(18,2))                         as revenue_usd,
        row_number() over (order by sum(a.revenue_usd) desc)              as revenue_rank
    from {{ ref('agg_daily_product') }} a
    join {{ ref('dim_product') }} p on p.product_id = a.product_id
    group by p.category_l1, p.category_l2
) ranked
where revenue_rank <= 15
