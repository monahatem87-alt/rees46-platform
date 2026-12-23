-- Completeness: every day must have the same number of events in staging and in the fact table.
-- Returns the days that differ (a passing test returns nothing).
with s as (select event_date, count_big(*) as n from {{ source('staging', 'events') }} group by event_date),
     f as (select event_date, count_big(*) as n from {{ ref('fct_events') }} group by event_date)
select coalesce(s.event_date, f.event_date) as event_date, s.n as staging_rows, f.n as fact_rows
from s
full outer join f on f.event_date = s.event_date
where coalesce(s.n, -1) <> coalesce(f.n, -1)
