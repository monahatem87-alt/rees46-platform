-- One row per day with the USD rates side by side.
select
    rate_date,
    max(case when quote = 'EUR' then rate end) as usd_to_eur,
    max(case when quote = 'GBP' then rate end) as usd_to_gbp
from {{ source('staging', 'fx_rates') }}
group by rate_date
