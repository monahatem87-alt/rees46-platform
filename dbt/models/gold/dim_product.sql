{{ config(
    materialized='incremental',
    unique_key='product_id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}
-- Product dimension. A product's brand, category or price can change during the
-- month, so the dimension keeps its latest values (SCD type 1).
--
-- Daily run: only the run's day is read. For each product seen that day, the newer
-- of (the row already in the table, the day's last event) wins, compared on
-- latest_event_ts, and first_seen_date keeps the earlier date. A rerun of any day,
-- in any order, gives the same result as a full rebuild.
with scope as (
    select *
    from {{ ref('stg_events') }}
    {% if is_daily_run() %}
    where event_date = '{{ var("run_date") }}'
    {% endif %}
),
latest as (
    select
        product_id, category_id, category_code, category_l1, category_l2, category_l3,
        brand, price_usd                                                          as latest_price_usd,
        event_ts                                                                  as latest_event_ts,
        min(event_date) over (partition by product_id)                            as first_seen_date,
        row_number() over (partition by product_id order by event_ts desc, event_id desc) as rn
    from scope
)
{% if is_daily_run() %}
{#- The day 4 table has no latest_event_ts yet: treat its rows as older (dbt adds the column). -#}
{%- set old_ts = 'e.latest_event_ts' if has_column(this, 'latest_event_ts') else 'cast(null as datetime2(0))' -%}
select
    d.product_id,
    case when keep_old.flag = 1 then e.category_id      else d.category_id      end as category_id,
    case when keep_old.flag = 1 then e.category_code    else d.category_code    end as category_code,
    case when keep_old.flag = 1 then e.category_l1      else d.category_l1      end as category_l1,
    case when keep_old.flag = 1 then e.category_l2      else d.category_l2      end as category_l2,
    case when keep_old.flag = 1 then e.category_l3      else d.category_l3      end as category_l3,
    case when keep_old.flag = 1 then e.brand            else d.brand            end as brand,
    case when keep_old.flag = 1 then e.latest_price_usd else d.latest_price_usd end as latest_price_usd,
    case when e.first_seen_date < d.first_seen_date then e.first_seen_date else d.first_seen_date end
                                                                                    as first_seen_date,
    case when keep_old.flag = 1 then {{ old_ts }}         else d.latest_event_ts  end as latest_event_ts
from latest d
left join {{ this }} e on e.product_id = d.product_id
cross apply (select case when {{ old_ts }} > d.latest_event_ts then 1 else 0 end as flag) keep_old
where d.rn = 1
{% else %}
select
    product_id, category_id, category_code, category_l1, category_l2, category_l3,
    brand, latest_price_usd, first_seen_date, latest_event_ts
from latest
where rn = 1
{% endif %}
