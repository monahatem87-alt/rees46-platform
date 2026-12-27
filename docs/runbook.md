# Runbook

How to run, check and fix the platform day to day. Every command is run in PowerShell from the
project folder, unless it says SSMS (connect to `localhost,14330`, SQL Server Authentication,
user `dw_etl`, password `DW_PASSWORD` from `.env`).

## Start, stop, check

| Task | Command |
| --- | --- |
| Start everything | `docker compose up -d` |
| Is everything healthy? (one command, PASS/FAIL) | `powershell -ExecutionPolicy Bypass -File scripts\check_all.ps1` |
| See the containers | `docker compose ps -a` (the `*-init` ones must show `Exited (0)`) |
| Stop and keep all data | `docker compose stop` |
| Start the live stream job | `docker compose --profile streaming up -d stream-processor` |
| Stop the live stream job (frees about 1 GB) | `docker compose stop stream-processor` |
| Optional Hive | `docker compose --profile hive up -d` |
| **Never on the demo machine** | `docker compose down -v` (deletes HDFS, the warehouse and Airflow history) |

Web pages:

| Page | Address |
| --- | --- |
| Airflow | http://localhost:8090 |
| Streamlit dashboard | http://localhost:8501 |
| HDFS | http://localhost:9870 |
| Spark | http://localhost:8081 |
| dbt docs | `docs\dbt_docs.html` (written by `scripts\day7.ps1`) |
| Power BI | `powerbi\REES46.pbip` (see `docs/powerbi.md`) |

## The daily pipeline

`rees46_daily_pipeline` runs once per October day (catch-up from 2019-10-01 to 2019-10-31, one
run at a time):

```
start -> [ingest_events, ingest_fx] -> raw_done -> raw_to_silver -> silver_to_warehouse -> dbt_build
```

Every task can be rerun safely. Each one replaces its own day: the raw files, the silver
partition, the staging rows, and the gold rows by `delete+insert`.

| Task | Command |
| --- | --- |
| Rerun one day | Airflow → the run → *Clear* (downstream). Or `docker compose exec airflow-scheduler airflow tasks clear rees46_daily_pipeline -s 2019-10-05 -e 2019-10-05 -y` |
| Rerun the whole month | `docker compose exec airflow-scheduler airflow tasks clear rees46_daily_pipeline -s 2019-10-01 -e 2019-10-31 -y` (about 40 minutes) |
| Rebuild only gold from staging | `docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && $DBT_BIN build --full-refresh'` |
| Save run times for a comparison | trigger `rees46_perf_snapshot` with a **new** label (it refuses to overwrite a saved label unless `replace=true`) |

## When something fails

1. **The Telegram alert arrives.** To turn it on once, run `scripts\setup_alerts.ps1`. It asks for the bot token, finds the chat id, writes `.env`, and sends a real test alert. The alert names the DAG, the task, the date and the log link. Every task has retries, so the alert means it failed every retry.
2. Open the task log in Airflow. Every job logs JSON lines with `stage`, `run_date`, row counts and seconds.
3. Use the table below, fix the cause, then *Clear* the failed task. The downstream tasks run again by themselves.

| Failed task | Usual cause | Fix |
| --- | --- | --- |
| `ingest_events` | No landing folder for that day | Run `rees46_prepare_landing` (needs `data\source\2019-Oct.csv`) |
| `ingest_fx` | Frankfurter API down or no internet | Wait and clear. The other tasks wait for it |
| `raw_to_silver` | "Silver events for ... are empty" | The raw file for that day is missing. Check `ingest_events` for the same day |
| `silver_to_warehouse` | SQL Server not ready, or out of memory | `docker compose ps` (sqlserver must be healthy), then clear |
| `dbt_build` | A data test failed | The log names the test. The bad rows are in SSMS: `SELECT * FROM rees46_dw.dq_failures.<test name>` |
| Any Spark task hangs on "Initial job has not accepted any resources" | Spark worker memory is too small | Keep `SPARK_WORKER_MEMORY` ≥ `SPARK_EXECUTOR_MEMORY` in `.env`, then `docker compose up -d` |

## Data quality: what to look at

```sql
-- one row per daily run: rows in/out, rejected, duplicates, error rate, dbt tests
SELECT * FROM rees46_dw.ops.v_daily_quality ORDER BY run_id;
-- bad rows and why
SELECT reject_reason, COUNT(*) FROM rees46_dw.quarantine.events_rejected GROUP BY reject_reason;
SELECT reject_reason, COUNT(*) FROM rees46_dw.quarantine.stream_events_rejected GROUP BY reject_reason;
-- every dbt test result of every run
SELECT TOP 50 * FROM rees46_dw.ops.dbt_results ORDER BY recorded_at DESC;
```

Quarantined rows are kept and never deleted, so they can be fixed at the source and the day
rerun. To show the rules working, use the demo:

1. Trigger `rees46_quality_demo` (a fake day 2099-12-31 with 8 bad rows, 3 duplicates and a new column).
2. Look at the results.
3. Trigger `rees46_quality_demo_cleanup`.

## A new column appears in the source (schema evolution)

Nothing breaks:

1. `raw_to_silver` keeps every unknown column in the JSON column `_extra`.
2. The task log shows a `schema change detected` line with the new column names.

To make it a real column:

1. Add it to `jobs/silver/transformations.py` (`EXPECTED_COLUMNS`) and to `stg_events.sql`.
2. Run the unit tests.
3. Rerun the days that should carry it.

## Live stream

| Task | How |
| --- | --- |
| Send events | Trigger `rees46_stream_producer` (day, events per second, how many, bad and duplicate rate), or run `scripts\day6.ps1` |
| Is it healthy? | SSMS: `SELECT * FROM rees46_dw.ops.v_stream_health ORDER BY minute DESC` (rows per second, latency) |
| After a crash | `docker compose --profile streaming up -d stream-processor`. It continues from its checkpoint in HDFS. Nothing is lost or counted twice, because a batch already in `ops.stream_batches` is skipped |

Do not delete the stream checkpoint (`/data/rees46/checkpoints/rees46_stream` in HDFS). It holds the Kafka offsets, and the batch numbers in `ops.stream_batches` depend on it.

## Dashboards

| Task | How |
| --- | --- |
| Refresh Power BI after new data | Open `powerbi\REES46.pbip` → Home → Refresh |
| Rebuild the dashboard views | `docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && $DBT_BIN build -s path:models/bi'` (the daily run also builds them) |
| Streamlit shows old numbers | It caches queries for 10 minutes. Wait, or `docker compose restart dashboard` |

## Secrets

All passwords live only in `.env`, which git ignores, and `.env.example` shows the names.

To change a password:

1. Edit `.env`.
2. Run `docker compose up -d`. The containers that use the password restart by themselves.

SQL Server's own `sa` password is set when the volume is first created. To change it later, use `ALTER LOGIN` in SSMS.

## Code changes

1. Work on a branch, for example `git checkout -b feature/my-change`.
2. Run the checks before a commit:
   - `docker compose exec spark-master python -m pytest -q`
   - `scripts\check_all.ps1`
3. Run `scripts\github_check.ps1` (no `.env`, data or password in any commit), then push the branch. GitHub Actions (`.github/workflows/ci.yml`) runs these checks:
   - ruff lint
   - 44 unit tests on local Spark
   - `dbt parse`
   - the compose file
   - a check that `.env` is not committed
   - a check that the Power BI project matches its generator
4. Merge when CI is green.

Never commit `data/` or `.env`. The REES46 files are "© Original Authors", for study use only.
