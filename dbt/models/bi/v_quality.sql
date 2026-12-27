select
    cast(substring(run_id, 12, 10) as date) as run_date,
    *
from {{ source('ops', 'v_daily_quality') }}
where run_id like 'scheduled__%'
