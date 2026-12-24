{{ config(materialized='incremental', unique_key='date_key', incremental_strategy='delete+insert') }}
-- Daily funnel per top-level category, ready for the dashboard.
-- Daily run: only the run's day is recomputed.
select
    f.date_key,
    p.category_l1,
    sum(case when f.event_type = 'view' then 1 else 0 end)             as views,
    sum(case when f.event_type = 'cart' then 1 else 0 end)             as carts,
    sum(case when f.event_type = 'purchase' then 1 else 0 end)         as purchases,
    sum(case when f.event_type = 'purchase' then f.price_usd else 0 end) as revenue_usd,
    count(distinct f.user_id)                                          as active_users,
    cast(sum(case when f.event_type = 'purchase' then 1.0 else 0 end)
         / nullif(sum(case when f.event_type = 'view' then 1 else 0 end), 0) as decimal(9,4))
                                                                       as view_to_purchase_rate
from {{ ref('fct_events') }} f
join {{ ref('dim_product') }} p on p.product_id = f.product_id
{% if is_daily_run() %}
where f.event_date = '{{ var("run_date") }}'
{% endif %}
group by f.date_key, p.category_l1
