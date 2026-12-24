{{ config(materialized='incremental', unique_key='date_key', incremental_strategy='delete+insert') }}
-- Calendar dimension: every day that has events.
-- Daily run: only the run's day is (re)written, read through the clustered index on event_date.
select distinct
    date_key,
    event_date                                         as full_date,
    datename(weekday, event_date)                      as day_name,
    (datepart(weekday, event_date) + @@datefirst - 2) % 7 + 1 as day_of_week,  -- 1 = Monday
    case when datename(weekday, event_date) in ('Saturday', 'Sunday') then 1 else 0 end as is_weekend,
    datepart(week, event_date) - datepart(week, datefromparts(year(event_date), month(event_date), 1)) + 1
                                                       as week_of_month,
    month(event_date)                                  as month_number,
    year(event_date)                                   as year_number
from {{ ref('stg_events') }}
{% if is_daily_run() %}
where event_date = '{{ var("run_date") }}'
{% endif %}
