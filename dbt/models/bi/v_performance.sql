select label, task_id, runs, avg_sec, min_sec, max_sec
from {{ source('ops', 'v_perf_by_task') }}
where task_id in ('dbt_build', '__whole_run__', 'raw_to_silver', 'silver_to_warehouse')
