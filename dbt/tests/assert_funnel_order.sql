-- Business rule: over a whole day, there cannot be more purchases than views.
select date_key, sum(views) as views, sum(purchases) as purchases
from {{ ref('agg_daily_category_funnel') }}
group by date_key
having sum(purchases) > sum(views)
