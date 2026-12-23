-- One row per clean event, with the names the gold layer uses.
select
    event_id,
    event_date,
    cast(convert(char(8), event_date, 112) as int) as date_key,
    event_ts,
    datepart(hour, event_ts)                       as event_hour,
    event_type,
    product_id,
    category_id,
    category_code,
    category_l1,
    category_l2,
    category_l3,
    brand,
    price                                          as price_usd,
    user_id,
    user_session
from {{ source('staging', 'events') }}
