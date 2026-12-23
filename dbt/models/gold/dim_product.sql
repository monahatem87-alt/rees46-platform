-- Product dimension. A product's brand, category or price can change during the
-- month, so the dimension keeps its latest values (SCD type 1).
with ranked as (
    select
        product_id, category_id, category_code, category_l1, category_l2, category_l3,
        brand, price_usd, event_ts,
        row_number() over (partition by product_id order by event_ts desc, event_id) as rn
    from {{ ref('stg_events') }}
),
first_seen as (
    select product_id, min(event_date) as first_seen_date
    from {{ ref('stg_events') }}
    group by product_id
)
select
    r.product_id,
    r.category_id,
    r.category_code,
    r.category_l1,
    r.category_l2,
    r.category_l3,
    r.brand,
    r.price_usd as latest_price_usd,
    f.first_seen_date
from ranked r
join first_seen f on f.product_id = r.product_id
where r.rn = 1
