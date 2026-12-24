# Performance: before and after

## What was measured

Run time of every task of `rees46_daily_pipeline` for the 31 days of October 2019,
copied from Airflow into `ops.task_durations` by the DAG `rees46_perf_snapshot`
(`label` = `before` / `after`). Same machine, same data, same Docker memory settings.

- **Before (day 4):** the gold dimensions, `fct_sessions` and `agg_daily_category_funnel`
  were rebuilt from all loaded days on every run, and the big tests scanned whole tables.
- **After (day 5):** those tables are built incrementally (dbt `delete+insert` on their key,
  only the keys the day touched), and the tests on the big tables check only the run's day.

Queries:
```sql
SELECT * FROM rees46_dw.ops.v_perf_by_task ORDER BY task_id, label;
SELECT * FROM rees46_dw.ops.v_perf_by_day  ORDER BY logical_date;
```

## Results on the real data (mona's laptop, 10.6 M events)

| Measure | Before | After | Change |
| --- | --- | --- | --- |
| `dbt_build`, average per day (s) | | | |
| `dbt_build`, day 31 (s) | | | |
| Whole run, average per day (s) | | | |
| Whole run, slowest day (s) | | | |
| Whole October (min) | | | |

Seen before the change: a run took about 1:05 on the first days and about 2:10 at the end of the month.

## Results in the development sandbox (synthetic data, 10.7 M events over 31 days)

`dbt build` for one day, run by hand with all 31 days already loaded (the situation of the
last day of the month). Sandbox: 4 CPU cores, SQL Server limited to 2 GB.

| Measure | Before (day 4 models) | After (day 5 models) |
| --- | --- | --- |
| `dbt build` for 2019-10-31 (s) | 106, 110 | 25, 25 |
| Slowest model | `dim_product` rebuild (about 46 s in an intermediate version) | `fct_sessions` (about 8 s) |
| `dbt build` per day, replaying 2019-10-01 to 2019-10-31 in order (s) | grows with the data | 20 to 33, flat (mean about 25) |
| Full rebuild of everything (`--full-refresh`) (s) | | 156 |

Correctness: after the 31-day incremental replay, every gold table had the same row count and
the same `CHECKSUM_AGG(BINARY_CHECKSUM(*))` as after a full rebuild.

A first version that recomputed `dim_product` from all events of the products seen that day
was only 2x faster (55 s), because almost every product appears every day. Reading only the
run's day and comparing with the row already in the table (`latest_event_ts`) removed that cost.

## Why it is faster

The work of a daily run now depends on the size of one day, not on the size of the whole
month, so the run time stays flat as data accumulates. The output is the same: dbt's tests
and the completeness test (staging rows = fact rows per day) pass in both versions.
