-- top 15 brands by revenue (brand unknown excluded)
select brand, purchases, revenue_usd, revenue_rank
from (
    select
        p.brand,
        cast(sum(a.purchases) as bigint)                                  as purchases,
        cast(sum(a.revenue_usd) as decimal(18,2))                         as revenue_usd,
        row_number() over (order by sum(a.revenue_usd) desc)              as revenue_rank
    from {{ ref('agg_daily_product') }} a
    join {{ ref('dim_product') }} p on p.product_id = a.product_id
    where p.brand <> 'unknown'
    group by p.brand
) ranked
where revenue_rank <= 15
