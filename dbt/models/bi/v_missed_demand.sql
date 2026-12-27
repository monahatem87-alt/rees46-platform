-- 25 products with many views (500+) and the lowest view-to-purchase rate
select product_id, category_code, brand, latest_price_usd, views, purchases, view_to_purchase, missed_rank
from (
    select
        p.product_id,
        p.category_code,
        p.brand,
        p.latest_price_usd,
        cast(sum(a.views) as bigint)                                      as views,
        cast(sum(a.purchases) as bigint)                                  as purchases,
        cast(sum(a.purchases) * 1.0 / nullif(sum(a.views), 0) as decimal(9,4)) as view_to_purchase,
        row_number() over (
            order by sum(a.purchases) * 1.0 / nullif(sum(a.views), 0), sum(a.views) desc
        )                                                                 as missed_rank
    from {{ ref('agg_daily_product') }} a
    join {{ ref('dim_product') }} p on p.product_id = a.product_id
    group by p.product_id, p.category_code, p.brand, p.latest_price_usd
    having sum(a.views) >= 500
) ranked
where missed_rank <= 25
