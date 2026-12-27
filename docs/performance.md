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

## Results on the real data (mona's laptop, 10.6 M events, 31 runs each)

Seconds per daily run, from `ops.v_perf_by_task` (before: taken 2026-12-27 from the day 4
runs of 2026-12-24; after: the day 5 rerun of 2026-12-27).

| Task | Before avg | Before min | Before max | After avg | After min | After max | Avg change |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `dbt_build` | 36.34 | 12.41 | 64.87 | 17.14 | 14.43 | 22.47 | **-53%** |
| Whole run | 88.63 | 61.38 | 136.24 | 71.42 | 63.94 | 87.88 | **-19%** |
| `raw_to_silver` (unchanged) | 23.87 | 21.79 | 27.50 | 24.00 | 22.13 | 27.89 | 0% |
| `silver_to_warehouse` (unchanged) | 19.27 | 17.06 | 22.74 | 20.08 | 18.40 | 22.70 | +4% |
| `ingest_events` (unchanged) | 1.85 | 0.88 | 3.54 | 1.92 | 1.12 | 3.64 | |
| `ingest_fx` (unchanged) | 1.47 | 0.63 | 20.48 | 2.18 | 0.52 | 15.79 | |

- The slowest day of `dbt_build` went from 64.87 s to 22.47 s (-65%), and the slowest whole
  run from 136.24 s to 87.88 s (-35%).
- Before, `dbt_build` grew from about 12 s on the first day to about 65 s at the end of the
  month (it rebuilt everything); after, it stays between 14 and 22 s.
- All of October: about 31 x 88.6 s = 46 min before, 31 x 71.4 s = 37 min after.
- The tasks that did not change (ingestion, silver, warehouse load) stay within a few percent,
  which shows the two measurements are comparable.

Note on how the "before" rows were kept: they were overwritten once by mistake (a second
snapshot with the label "before"), then restored from Airflow's `task_instance_history` by the
DAG `rees46_perf_restore_before`, which only writes when the restored task numbers match the
original ones exactly. The per-day `__whole_run__` values are rebuilt from the task times
(state `reconstructed`, within about 1 s of the original per run); the averages above are the
original ones. `rees46_perf_snapshot` now refuses to overwrite a saved label.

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

## Streaming path (real PC, `scripts\day6.ps1`, 27 December 2026)

| Measure | Value |
| --- | --- |
| Micro-batch trigger | every 10 s |
| Events processed | 18,000 in 5 batches |
| Average latency, Kafka to SQL Server | 8.86 s |
| Slowest batch | 20.26 s |
| Crash test | 6,000 sent while stopped, exactly 6,000 processed after the restart |
| Resources | driver 512 MB, one executor 768 MB / 1 core, run next to the batch stack |
