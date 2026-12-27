# REES46 eCommerce Data Platform

A data engineering graduation project: an end-to-end pipeline that takes raw
eCommerce behaviour events (view, cart, purchase), lands them in an HDFS data
lake, cleans them with Spark, models them as a star schema in SQL Server with
dbt, and serves them to a Power BI dashboard. Airflow orchestrates every step,
and a Kafka stream replays live events.

> Status: **complete** (day 8 of 9). Everything runs on one laptop with one
> `docker compose up -d`. Each day has its own one-command script that prints PASS or FAIL.
> `scripts\check_all.ps1` checks the whole project before a demo.

**For the reviewer:**

| | |
| --- | --- |
| **The project story**, with all 51 screenshots from the real laptop, day by day | [docs/project_story.md](docs/project_story.md) ([PDF](docs/REES46_project_story.pdf)) |
| **The presentation** (15 slides) | [PDF](docs/REES46_presentation.pdf) ([HTML](docs/REES46_presentation.html), open after download) |
| **The streaming part**: code, how to run it, results | [jobs/stream/](jobs/stream/), [Day 6](#day-6-live-events-with-kafka-and-spark-structured-streaming-one-step-at-a-time), [story: day 6](docs/project_story.md#day-6-live-events-with-kafka-and-spark-structured-streaming) |
| All screenshots as files, with captions | [docs/screenshots/](docs/screenshots/README.md) |

The data itself is not in the repository (Kaggle licence "Data files © Original Authors");
[docs/data.md](docs/data.md) says where to download it.

**Read next:**

- [Requirements map](#requirements-map)
- [Architecture](#architecture)
- [Run it](#run-it)
- [Design decisions](#design-decisions)
- [Challenges and how they were solved](#challenges-and-how-they-were-solved)
- [docs/runbook.md](docs/runbook.md)

## The business problem

An online multi-category store wants to know where shoppers drop out of the
buying journey and what drives revenue. The pipeline answers three questions:

1. **Funnel:** what share of views turn into purchases, and how does that
   differ by category? (Cart events are incomplete in the source for some
   categories, so cart rates are shown only with that note; see
   [docs/data.md](docs/data.md#known-data-issues).)
2. **Revenue drivers:** which brands and categories bring the most revenue?
3. **Timing and missed demand:** at which hours and days do people buy, and
   which products are viewed a lot but rarely bought?

## Requirements map

Where each requirement of the project brief is met:

| # | Requirement | Where |
| --- | --- | --- |
| 1 | Two source types, batch + streaming, more than 1M rows | Kaggle CSV (42M rows, sampled to 10.6M) + Frankfurter REST API (`jobs/ingest/`), Kafka replay (`jobs/stream/producer.py`) |
| 2 | Data lake, SQL Server warehouse, Medallion layers | HDFS raw (bronze) and silver, SQL Server `staging` → `gold` (star schema) → `bi` |
| 3 | Real processing tool, cleaning, star schema + ERD, incremental loading | Spark (`jobs/raw_to_silver.py`, `jobs/silver/transformations.py`), dbt (`dbt/models/`), [docs/erd.md](docs/erd.md), incremental by day everywhere |
| 4 | Airflow orchestration with dependencies, retries, failure handling | `airflow/dags/rees46_daily_pipeline.py` (retries, timeouts, alert callback), no manual steps per run |
| 5 | Data tests (unique, not null, relationships, ranges) + quarantine | 48 dbt tests incl. own `value_between`, failures kept in `dq_failures`; `quarantine.events_rejected` (8 rules), `quarantine.stream_events_rejected` |
| 6 | Structured logging, failure alerts, metrics | JSON logs (`log_event` in `jobs/common/spark_utils.py`), Telegram alert (`airflow/dags/common/alerts.py`, set up and tested by `scripts\setup_alerts.ps1`), `ops.pipeline_metrics`, `ops.v_daily_quality`, `ops.dbt_results` |
| 7 | One command with Docker Compose, secrets in env vars | `docker compose up -d`, everything in `.env` (git-ignored, `.env.example` shows the names). Runs locally; cloud/Terraform is an optional extra (not done) |
| 8 | Git, modular code, unit tests, CI, requirements file | Git history tagged `day1` … `day8`, feature branch for day 8, 46 pytest tests, GitHub Actions (`.github/workflows/ci.yml`), `requirements*.txt` |
| 9 | Dashboard answering 3 business questions | Power BI `powerbi/REES46.pbip` ([docs/powerbi.md](docs/powerbi.md)) + Streamlit on http://localhost:8501 |
| 10 | README, architecture diagram, design decisions, demo | this file, [Architecture](#architecture), [Design decisions](#design-decisions), [Challenges](#challenges-and-how-they-were-solved) |
| 11 | Streaming / CDC / Lakehouse; lineage; performance tuning with numbers; schema evolution | Spark Structured Streaming with exactly-once results (Day 6); [docs/lineage.md](docs/lineage.md) + dbt docs; [docs/performance.md](docs/performance.md) (dbt per day −53%); unknown columns kept in `_extra` (Day 3) |

## Architecture

![Architecture](docs/img/architecture.png)

The same picture as Mermaid (GitHub draws it) is in [docs/lineage.md](docs/lineage.md), with the streaming path too.

```
 REES46 CSV (Kaggle) ─┐
 Frankfurter API ─────┼─► HDFS raw ─► Spark ─► HDFS silver ─► Spark ─► SQL Server staging ─► dbt ─► gold ─► bi views ─► Power BI / Streamlit
                      │   (Bronze)            (Silver)   └─► quarantine                  (star schema + tests)
 Kafka rees46.events ─┴─► Spark Structured Streaming ─► stream.event_metrics_minute ─► Streamlit (live tab)
                         ▲ every batch step is scheduled, retried and alerted by Airflow (Telegram on failure)
```

| Layer | Where | Built by |
| --- | --- | --- |
| Raw / Bronze | HDFS `/data/rees46/raw` | ingestion scripts |
| Silver | HDFS `/data/rees46/silver` (Parquet) | Spark |
| Quarantine | HDFS `/data/rees46/quarantine` + SQL `quarantine` schema | Spark |
| Gold | SQL Server `rees46_dw.gold` (star schema) | dbt |
| Serving | SQL Server `rees46_dw.bi` (one view per visual) | dbt |
| Ops | SQL Server `rees46_dw.ops` (metrics, watermarks) | every job |

## Services

| Service | What it does | URL / port on your PC |
| --- | --- | --- |
| namenode, datanode | HDFS data lake | http://localhost:9870 |
| spark-master, spark-worker | Spark 3.5 standalone cluster | http://localhost:8081 |
| kafka | Kafka 3.9 in KRaft mode (no ZooKeeper) | localhost:29092 |
| sqlserver | SQL Server 2022 Developer (the warehouse) | `localhost,14330` in SSMS (SQL Server Authentication, user `dw_etl` or `sa`) |
| airflow-webserver, airflow-scheduler, postgres | Airflow 2.11 (LocalExecutor) | http://localhost:8090 |
| dashboard | Streamlit dashboard | http://localhost:8501 |
| stream-processor (profile `streaming`) | Spark Structured Streaming job | — |
| hive (optional profile) | HiveServer2 over the HDFS files | localhost:10000 |
| *-init | one-shot setup: HDFS folders, Kafka topic, warehouse DB, Airflow user | — |

## Requirements

- Docker Desktop with WSL 2 (Windows) or Docker Engine (Linux).
- **Memory for Docker: 8 GB.** On a 16 GB laptop set it in
  `%UserProfile%\.wslconfig` and close heavy programs (browsers, IDEs) while the stack runs:
  ```
  [wsl2]
  memory=8GB
  processors=8
  swap=4GB
  ```
  then run `wsl --shutdown` and restart Docker Desktop.
- Free disk: about 15 GB. Put the project folder (and the Kaggle download) on the drive with the most space; Docker images and the HDFS volume (about 8 GB together) stay on Docker's own disk.
- Internet on the first build (Docker images, pip packages, Maven jars).

## Run it

```bash
# 1. Settings and passwords (once)
cp .env.example .env          # Windows PowerShell: copy .env.example .env
#    edit .env: change every ChangeMe_ password, and set AIRFLOW_FERNET_KEY

# 2. Start everything (first build takes about 10 minutes)
docker compose up -d --build

# 3. Check that all services are up (init containers show "Exited (0)")
docker compose ps -a
```

Then open Airflow at http://localhost:8090 (user and password from `.env`),
switch on the DAG **`platform_smoke_test`** and trigger it. All five tasks
green means the environment works end to end:

| Task | Proves |
| --- | --- |
| `check_hdfs` | HDFS is up and the lake folders exist |
| `check_kafka` | Kafka is up and topic `rees46.events` exists |
| `check_sqlserver` | the warehouse DB and its 4 schemas exist |
| `spark_hdfs_to_sqlserver` | a Spark job on the cluster writes to HDFS and to SQL Server |
| `dbt_debug` | dbt connects to SQL Server |

Optional Hive:

```bash
docker compose --profile hive up -d
docker exec -it hive beeline -u jdbc:hive2://localhost:10000/
```

Stop: `docker compose down` (keeps data). Reset everything: `docker compose down -v`.

## Day 2: load the data (one step at a time)

Each step ends with one check. Do not start the next step until the check passes.

**Step 1. Download the October file from Kaggle.**
Open https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store,
sign in, open the *Data* tab, select `2019-Oct.csv` and download it.
*Check:* the zip finished downloading (it is a few GB).

**Step 2. Unzip it into the project's `data\source` folder** (on D:, next to `docker-compose.yml`).
*Check:* `data\source\2019-Oct.csv` exists (several GB).

**Step 3. In Airflow, switch on and trigger `rees46_prepare_landing`.**
It keeps about 25% of the users (`REES46_SAMPLE_MOD=4` in `.env`) and writes one file per day.
It takes a few minutes.
*Check:* both tasks are green, and `data\landing\rees46_events` has 31 folders, `event_date=2019-10-01` to `event_date=2019-10-31`.
After this check you may delete `2019-Oct.csv` and its zip to free disk space.

**Step 4. Switch on `rees46_daily_pipeline`.**
Airflow runs it once per day of October 2019, one day after another (catchup).
*Check:* 31 green runs. Each day is now in HDFS: http://localhost:9870 → *Utilities* → *Browse the file system* → `/data/rees46/raw/events`.

**Step 5. Look at the numbers in SSMS** (server `localhost,14330`, user `dw_etl`):
```sql
SELECT * FROM rees46_dw.ops.pipeline_metrics ORDER BY run_id, stage;
SELECT * FROM rees46_dw.ops.watermarks;
```
*Check:* one `ingest_events` and one `ingest_fx` row per day, and the `raw_events` watermark is `2019-10-31`.
Write the total row count in `docs/data.md`.

### How the ingestion works

| Piece | What it does |
| --- | --- |
| `jobs/prepare_landing.py` (Spark, once) | Reads the monthly CSV with an explicit schema, keeps users where `xxhash64(user_id) mod 4 = 0` (all their events), writes one gzip CSV per day to the landing zone |
| `jobs/ingest/events.py` | Copies one day's landing file to `hdfs:///data/rees46/raw/events/event_date=<day>/` unchanged. A rerun replaces the day, so nothing is duplicated |
| `jobs/ingest/fx.py` | Calls the Frankfurter API for that day (timeout, 3 retries with backoff) and stores the answer as received in `raw/fx/rate_date=<day>/rates.json` |
| `airflow/dags/common/metrics.py` | Writes time, rows and status of every step to `ops.pipeline_metrics`, also on failure |
| `ops.watermarks` | Last loaded day per source (never moves backwards) |
| `sql/hive/01_raw_tables.sql` | Optional Hive table over the raw files |

Unit tests: `docker compose exec spark-master python -m pytest -q`

## Day 3: the silver layer (one step at a time)

The daily DAG now has a fourth task, `raw_to_silver`. It cleans each day and
puts every bad row aside with the reason, instead of dropping it silently.
Each step ends with one check.

**Step 1. Put the day 3 files in the project folder** (keep your `.env`), then start the stack:
```
docker compose up -d
```
No new image is needed. The SQL Server init script runs again and adds the table `quarantine.events_rejected`.
*Check:* `docker compose ps -a` shows `sqlserver-init` as `Exited (0)`.

**Step 2. Run the silver task for every day.**
- If `rees46_daily_pipeline` has never run: switch it on in Airflow.
- If it already ran with the day 2 files: run this once, so Airflow reruns all October days with the new task (raw ingestion is repeated too, which is safe):
```
docker compose exec airflow-scheduler airflow tasks clear rees46_daily_pipeline -s 2019-10-01 -e 2019-10-31 -y
```
*Check:* in the DAG's *Grid* view, every day has 4 green tasks, the last one `raw_to_silver`.

**Step 3. Look at the quality numbers in SSMS:**
```sql
SELECT run_id, stage, rows_in, rows_out, rows_rejected, duration_sec
FROM rees46_dw.ops.pipeline_metrics WHERE stage = 'silver_events' ORDER BY run_id;

SELECT reject_reason, COUNT(*) AS rows_rejected
FROM rees46_dw.quarantine.events_rejected GROUP BY reject_reason;
```
*Check:* 31 rows in the first result, and `rows_out` is close to `rows_in` for every day.
`rows_in - rows_out - rows_rejected` is the number of exact duplicates that were removed.
Write the totals in `docs/data.md`.

**Step 4 (optional). Query silver from Hive:**
```
docker compose --profile hive up -d hive
docker exec -i hive beeline -u jdbc:hive2://localhost:10000/ -f /dev/stdin < sql/hive/02_silver_tables.sql
```
*Check:* a views/carts/purchases table per day. Stop Hive afterwards: `docker compose stop hive`.

### What the silver job does (`jobs/raw_to_silver.py`)

| Step | Rule |
| --- | --- |
| Schema alignment | Column names are trimmed and lower-cased. A missing column is added as null. A new, unknown column is not dropped: it is kept as JSON in `_extra`, and the change is logged as `schema change detected` |
| Types | `event_time` (`2019-10-01 00:00:00 UTC`) becomes timestamp `event_ts`; ids become bigint; price becomes double, rounded to 2 places |
| Clean values | Text is trimmed and lower-cased; empty `brand` / `category_code` become `unknown`; `category_code` is split into `category_l1..l3` |
| Quality rules (first broken rule wins) | `bad_event_time`, `wrong_day` (event not on the run's day), `bad_event_type` (not view/cart/purchase), `missing_product_id`, `missing_user_id`, `missing_price`, `negative_price`, `zero_price_purchase` |
| Quarantine | Rejected rows keep their original values plus `reject_reason`: Parquet in `hdfs:///data/rees46/quarantine/events/` and the table `quarantine.events_rejected` |
| Duplicates | Exact repeats (same time, type, product, user, session, price) are removed |
| Output | Parquet in `hdfs:///data/rees46/silver/events/event_date=<day>/`, one partition per day |
| Exchange rates | The raw JSON becomes rows `(rate_date, effective_date, base, quote, rate)` in `silver/fx_rates/`. On weekends the ECB publishes nothing, so `effective_date` is the last working day |
| Metrics | `silver_events` and `silver_fx` rows in `ops.pipeline_metrics`. The task fails if a day ends with 0 valid rows |

A rerun of a day replaces that day in silver, in the HDFS quarantine and in
`quarantine.events_rejected`, so nothing is ever counted twice.

Unit tests (46 tests, including one per quality rule, the schema-evolution case, the event key, the quality demo file and dbt results):
`docker compose exec spark-master python -m pytest -q`

## Day 4: the warehouse and the star schema (one step at a time)

The daily DAG now ends with two more tasks: `silver_to_warehouse` (Spark loads
the day into SQL Server `staging`) and `dbt_build` (dbt builds the `gold` star
schema and runs every data test). The diagram is in [docs/erd.md](docs/erd.md).
Each step ends with one check.

**Step 1. Put the day 4 files in the project folder** (keep your `.env`), then start the stack:
```
docker compose up -d
```
No new image is needed. The SQL Server init script adds `staging.events` and `staging.fx_rates`.
*Check:* `docker compose ps -a` shows `sqlserver-init` as `Exited (0)`.

**Step 2. Rerun October with the new tasks.** The DAG may be paused or half-way; this works in both cases:
```
docker compose exec airflow-scheduler airflow tasks clear rees46_daily_pipeline -s 2019-10-01 -e 2019-10-31 -y
```
Then make sure the DAG is switched on in Airflow. Each day takes about 2 minutes (about 1 hour for October).
You can stop the computer in the middle: after `docker compose up -d` Airflow carries on where it stopped.
*Check:* in the *Grid* view, every day has 7 green tasks, the last one `dbt_build`.

**Step 3. Look at the star schema in SSMS** (server `localhost,14330`, user `dw_etl`):
```sql
SELECT COUNT_BIG(*) AS events FROM rees46_dw.gold.fct_events;
SELECT TOP 10 * FROM rees46_dw.gold.agg_daily_category_funnel ORDER BY revenue_usd DESC;
```
*Check:* the first number is above 1,000,000 and equals the sum of `rows_out` of `silver_events` in `ops.pipeline_metrics`.
Write it in `docs/data.md` (row *Gold (SQL Server fact)*).

**Step 4 (optional). Draw the diagram in SSMS:** *rees46_dw → Database Diagrams → New Database Diagram*, add the `gold` tables.
*Check:* you can see `fct_events` in the middle with the dimensions around it.

### How the warehouse is built

| Piece | What it does |
| --- | --- |
| `jobs/silver_to_warehouse.py` (Spark) | Reads only the run's day from silver, adds `event_id` (a hash of the event's columns), deletes that day from `staging.events`, then appends it with JDBC bulk copy. Checks the row count afterwards. Same for `staging.fx_rates` |
| `dbt/models/staging` | Views over the staging tables, with the names the gold layer uses |
| `dbt/models/gold` | `fct_events` (incremental: only the run's day is deleted and inserted again), `fct_sessions`, `agg_daily_category_funnel`, and the dimensions `dim_date`, `dim_product`, `dim_user`. `dim_event_type` is a seed (CSV) |
| Currency | `price_eur` and `price_gbp` use the ECB rate of the same day from the Frankfurter data |
| dbt tests (50) | `unique` and `not_null` on every key; `relationships` from the fact to each dimension (referential integrity); `accepted_values`; a custom `value_between` test for ranges (prices, rates, durations); two singular tests: staging and fact have the same rows per day, and no day has more purchases than views |
| Failed test rows | Kept in schema `dq_failures`, one table per test, so you can see exactly which rows broke a rule |
| `ops.watermarks` | `warehouse_events` = last day loaded into SQL Server |

Run dbt by hand (all days, then tests):
`docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && $DBT_BIN build'`

## Day 5: monitoring, data quality and performance (one step at a time)

Day 5 adds no new pipeline step. It makes the pipeline observable and faster:
- every dbt model and test result of every run is saved in `ops.dbt_results`;
- `ops.v_daily_quality` shows per day: raw rows, silver rows, rejected rows, duplicates, error rate, dbt tests passed / warned / failed;
- the gold tables are now built incrementally (only what the day changed), and their tests check only the new day;
- three helper DAGs: `rees46_perf_snapshot` (run times before/after), `rees46_quality_demo` (+ `_cleanup`) and `rees46_alert_test`.

Each step ends with one check. **Do the steps in this order**: step 2 must run before step 3,
because step 3 replaces the run times that step 2 saves.

**Step 1. Put the day 5 files in the project folder** (keep your `.env`), then start the stack:
```
docker compose up -d
```
No new image is needed. The SQL Server init script adds `ops.dbt_results`, `ops.task_durations` and three views.
*Check:* `docker compose ps -a` shows `sqlserver-init` as `Exited (0)`, and Airflow lists the 4 new DAGs.
Switch on all 4 with their toggle (new DAGs start paused; they never run on their own, only when you trigger them).

**Step 2. Save the "before" run times.** In Airflow, open `rees46_perf_snapshot`, click *Trigger DAG w/ config*, set `label` = `before`, and trigger.
(A label that is already saved is never overwritten unless you also tick `replace`. If "before" was overwritten by mistake, `rees46_perf_restore_before` restores it from Airflow's history; see `docs/performance.md`.)
It copies the October run times (day 4 version, gold rebuilt every day) into `ops.task_durations`.
*Check:* in SSMS
```sql
SELECT * FROM rees46_dw.ops.v_perf_by_task WHERE label = 'before' ORDER BY avg_sec DESC;
```
shows 8 rows (7 tasks + `__whole_run__`), each with `runs` = 31.

**Step 3. Rerun October with the incremental gold:**
```
docker compose exec airflow-scheduler airflow tasks clear rees46_daily_pipeline -s 2019-10-01 -e 2019-10-31 -y
```
Make sure the DAG is switched on.
*Check:* 31 green runs again (7 tasks each).

**Step 4. Save the "after" run times and compare.** Trigger `rees46_perf_snapshot` again with `label` = `after` (the default).
```sql
SELECT * FROM rees46_dw.ops.v_perf_by_task ORDER BY task_id, label;
SELECT * FROM rees46_dw.ops.v_perf_by_day ORDER BY logical_date;
```
*Check:* `dbt_build` is faster in `after`, and in `v_perf_by_day` the `dbt_after_sec` column stays about flat while `dbt_before_sec` grows day by day.
Write the numbers in `docs/performance.md`.

**Step 5. Look at the quality history:**
```sql
SELECT * FROM rees46_dw.ops.v_daily_quality ORDER BY run_id;
```
*Check:* 31 rows; `tests_fail` is 0 everywhere. `rejected_rows` is 0 for the real data (see below why that is expected), and `duplicate_rows` shows what the silver job removed.

**Step 6. Show the quarantine with bad rows.** Trigger `rees46_quality_demo`.
It writes 31 rows for the fake day 2099-12-31 (20 good, 3 duplicates, 8 bad, one per rule, plus a new column `coupon_code`) and runs the normal silver job on them. October is not touched.
*Check:* 3 green tasks, and in SSMS
```sql
SELECT reject_reason, event_time, event_type, product_id, user_id, price
FROM rees46_dw.quarantine.events_rejected WHERE event_date = '2099-12-31';
```
shows 8 rows, one per reason. Take the screenshot now.

**Step 7. Remove the demo rows.** Trigger `rees46_quality_demo_cleanup`.
*Check:* the same query returns 0 rows, and `ops.v_daily_quality` has 31 rows again (no `quality_demo` row).

**Step 8. Test the failure alert.** Trigger `rees46_alert_test`. It fails on purpose.
*Check:* the task is red. Without Telegram, its log shows `Telegram not configured, alert not sent`.
With Telegram (optional): create a bot with @BotFather, put `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` in `.env`,
run `docker compose up -d`, trigger again, and the message arrives on your phone.

### Why the quarantine is empty for the real data

The REES46 export is machine-generated: in the October run every row had a valid `event_time`
in UTC, one of the three event types, a product id, a user id and a price of 0 or more (0 rejected
rows in 31 days). The columns with missing values
are `category_code`, `brand` and `user_session`, and the silver job fills or keeps those instead of
rejecting the row. So zero rejections is the expected result, not a rule that never fires:
- each of the 8 rules has its own unit test (`tests/test_silver.py`),
- `rees46_quality_demo` shows each rule catching its row on the real pipeline,
- the silver job still removes exact duplicate rows, visible as `duplicate_rows` in `ops.v_daily_quality`.

### What made the pipeline slower every day, and the fix

In day 4, `dim_date`, `dim_product`, `dim_user`, `fct_sessions` and `agg_daily_category_funnel`
were rebuilt from the whole month on every run, and the tests on `fct_events` and `staging.events`
scanned the whole table. Day 1 read 1 day of data, day 31 read 31 days, so the run time grew with the data.

Day 5 builds them incrementally (dbt `delete+insert` on their key):

| Table | Daily run reads |
| --- | --- |
| `dim_date`, `agg_daily_category_funnel` | only the run's day |
| `dim_product` | only the run's day: for each product seen that day, the newer of (row in the table, day's last event) wins, compared on `latest_event_ts` |
| `dim_user` | users active that day, recomputed from all their events |
| `fct_sessions` | sessions with events that day, recomputed from all their events (a session across midnight stays one row) |
| tests on `fct_events`, `staging.events`, `fct_sessions` | only the run's day (`where` config); the event id contains the timestamp, so a duplicate can only be inside one day |

Measured in the sandbox on 10.7 million events (31 days, the same size as the real run), dbt for
the last day of October took **about 110 s before and about 25 s after**. The gold tables are
identical to a full rebuild (checked with a checksum of every table). See [docs/performance.md](docs/performance.md).

A full rebuild is still possible by hand: `dbt build --full-refresh`.

## Day 6: live events with Kafka and Spark Structured Streaming (one step at a time)

The batch pipeline loads October day by day. Day 6 adds a **streaming path** next to it:
a producer replays one October day into Kafka as live events, and a Spark Structured
Streaming job cleans them and updates per-minute numbers in SQL Server every 10 seconds.

```
landing day ──> rees46_stream_producer ──> Kafka rees46.events (3 partitions)
                                               │
                                   stream-processor (Spark Structured Streaming)
                                   ├── HDFS /data/rees46/stream/events/batch_id=N     (Parquet)
                                   ├── HDFS /data/rees46/stream/quarantine/batch_id=N
                                   ├── SQL Server stream.event_metrics_minute          (per minute, event type)
                                   ├── SQL Server quarantine.stream_events_rejected
                                   └── SQL Server ops.stream_batches / ops.v_stream_health
```

**Quick way (one command).** After putting the day 6 files in the project folder (keep your `.env`), run in PowerShell from the project folder:
```
powershell -ExecutionPolicy Bypass -File scripts\day6.ps1
```
It starts the stack, restores the "before" run times if needed (see `docs/performance.md`), starts the
streaming job, sends 12,000 live events, runs the crash test with 6,000 more, stops the streaming job
and prints PASS or FAIL for each part (about 5 minutes). The steps below do the same by hand.

Each step ends with one check.

**Step 1. Put the day 6 files in the project folder** (keep your `.env`), then:
```
docker compose up -d
```
*Check:* `sqlserver-init` is `Exited (0)`, and Airflow shows the new DAG `rees46_stream_producer`. Switch it on.

**Step 2. Start the streaming job** (it keeps running until you stop it):
```
docker compose --profile streaming up -d stream-processor
```
*Check:* after about 30 seconds, `docker logs stream-processor` shows a line with `"msg": "stream started"`.

**Step 3. Send live events.** In Airflow, *Trigger DAG w/ config* on `rees46_stream_producer`, keep the defaults
(day `2019-10-31`, 200 events per second, 60,000 events, so about 5 minutes).
*Check:* while it runs, this query in SSMS shows new minutes and growing numbers every 10 seconds:
```sql
SELECT TOP 12 * FROM rees46_dw.stream.event_metrics_minute ORDER BY window_start DESC, event_type;
```

**Step 4. Look at the stream's health and quarantine:**
```sql
SELECT * FROM rees46_dw.ops.v_stream_health ORDER BY minute DESC;
SELECT reject_reason, COUNT(*) AS n FROM rees46_dw.quarantine.stream_events_rejected GROUP BY reject_reason;
```
*Check:* `rows_per_sec` is about 200, `avg_latency_sec` (Kafka to SQL Server) is a few seconds,
and the quarantine has about 0.2% of the events with 4 reasons (the producer breaks them on purpose).

**Step 5. Prove nothing is lost or counted twice after a crash.** Trigger the producer again, and while it runs:
```
docker compose restart stream-processor
```
*Check:* when the producer task is green, open its log and note `sent` and `duplicate`. Then
```sql
SELECT SUM(rows_in) FROM rees46_dw.ops.stream_batches;
```
equals the total `sent - duplicate` of all producer runs: the job restarted from its checkpoint, did not skip
anything, and the duplicate messages were dropped.

**Step 6. Stop the streaming job** when you are done (it uses about 1 GB):
```
docker compose stop stream-processor
```
*Check:* `docker compose ps` no longer lists `stream-processor` as running.

### Results on the real PC (`scripts\day6.ps1`, 27 December 2026)

| Check | Result |
| --- | --- |
| Live events processed | 18,000 in 5 micro-batches, none lost |
| Rejected into `quarantine.stream_events_rejected` | 39 (bad_event_time 8, bad_event_type 7, missing_product_id 11, negative_price 13) |
| Latency, Kafka to SQL Server | 8.86 s on average, 20.26 s for the slowest batch |
| Crash test (job stopped, 6,000 events sent, job started again) | exactly 6,000 processed after the restart: nothing lost, nothing counted twice |

### How the streaming job works (`jobs/stream/`)

| Piece | What it does |
| --- | --- |
| `producer.py` | Reads the first N events of a landing day in time order (without loading the whole day), sends one JSON message per event at a fixed rate. Key = `user_id`, so a user's events stay in order in one partition. `event_time` = time of sending; the 2019 time is kept as `original_event_time`. Idempotent Kafka producer (`acks=all`) |
| Bad and duplicate messages | `bad_rate` (default 0.2%) breaks a message in one of 4 ways; `dup_rate` (0.2%) sends a message twice |
| `processor.py` | Kafka source, 10-second micro-batches (`maxOffsetsPerTrigger` 20,000). Same typing and quality rules as the silver layer (without `wrong_day`). `dropDuplicatesWithinWatermark` on `event_id` with a 2-minute watermark on the Kafka time |
| Exactly-once results | The checkpoint on HDFS stores the Kafka offsets of every batch. A replayed batch overwrites its own Parquet folder, and its SQL Server part is skipped because its `batch_id` is already in `ops.stream_batches` (same transaction as the minute numbers) |
| Resources | Driver 512 MB in its own container, one executor of 768 MB and 1 core, so the daily batch jobs still fit on the worker |
| `sql/hive/03_stream_tables.sql` | Optional Hive table over the streaming Parquet |

## Day 7: dashboards and lineage (one command)

Day 7 answers the three business questions on two dashboards and adds lineage documentation:

- **Power BI** (`powerbi/REES46.pbip`): a ready-made report with 4 pages. The steps are in `docs/powerbi.md`.
- **Streamlit** (http://localhost:8501): a web dashboard that is part of the Docker stack, so it starts with everything else. It also has a live stream tab.
- **dbt docs** (`docs/dbt_docs.html`): the lineage graph inside the warehouse, from `staging.events` to both dashboards. It is one HTML file.
- **`docs/lineage.md`**: lineage from end to end, from the Kaggle file to the dashboards, including the streaming path.

| Business question | Where it is answered |
|---|---|
| 1. Where do shoppers drop off between viewing and buying? | session funnel + view to purchase rate by category |
| 2. Which categories and brands bring the revenue? | top 15 categories and brands, revenue per day |
| 3. When do people buy, and which popular products do not sell? | weekday × hour matrix, 25 products with 500+ views and the lowest view to purchase rate |

Cart events are incomplete in the source (some categories show more purchases than carts, see `docs/data.md`). That is why the funnel compares categories by **view to purchase**.

**One command.** Put the day 7 files in the project folder (keep your `.env`), then run in PowerShell from the project folder:
```
powershell -ExecutionPolicy Bypass -File scripts\day7.ps1
```

It takes about 5 minutes and prints PASS or FAIL for each part:

1. Starts the stack and builds the dashboard container.
2. Builds the new dbt models (2 gold tables + 10 `bi` views).
3. Checks that every view has rows.
4. Writes `docs/dbt_docs.html`.
5. Checks the dashboard.
6. Opens the dashboard, the dbt docs and the Power BI report.

In Power BI, log in with Database, `dw_etl`, and the `DW_PASSWORD` from `.env`. Then click Refresh.

### How the dashboards get their data

| Piece | What it does |
| --- | --- |
| `gold.agg_daily_product`, `gold.agg_hourly_activity` | New incremental aggregates (per product per day, per hour per event type), so a dashboard never scans the 10M-row fact |
| `bi.*` views (`dbt/models/bi/`) | One small view per visual (1 to 168 rows). Power BI imports them in seconds, and the business logic stays in dbt, where it is tested and versioned |
| `dbt/models/exposures.yml` | Declares both dashboards, so the dbt lineage graph ends at the dashboards |
| `powerbi/build_pbip.py` | Writes the Power BI project (TMDL model + PBIR report) from one description, so the report is code, reviewed and versioned like the rest. `tests/test_powerbi.py` checks that every visual and measure names a real column |
| `docker/dashboard/app.py` | Streamlit app. It reads the gold tables with the DW login from `.env`, and caches queries for 10 minutes |

## Memory budget

Measured on the test machine with everything idle (Hive off):

| Service | Idle RAM |
| --- | --- |
| airflow-webserver | ~860 MB |
| sqlserver | ~790 MB (capped by `SQLSERVER_MEMORY_LIMIT_MB`) |
| airflow-scheduler | ~420 MB (+ Spark driver while a job runs, `SPARK_DRIVER_MEMORY`) |
| kafka | ~380 MB (`KAFKA_HEAP_OPTS`) |
| namenode + datanode | ~640 MB (`HDFS_HEAPSIZE_MB`) |
| spark-master + spark-worker | ~450 MB (+ executors while a job runs, `SPARK_WORKER_MEMORY`) |
| postgres | ~50 MB |
| hive (optional) | ~820 MB |
| stream-processor (optional) | ~490 MB, plus its executor on the worker (~500 MB) |
| dashboard (Streamlit) | ~50 MB idle |
| **Total idle** | **about 3.6 GB** (about 6 GB while a Spark job runs) |

All limits live in `.env`. On a machine with less memory, lower
`SPARK_WORKER_MEMORY` to `1g` and `SQLSERVER_MEMORY_LIMIT_MB` to `1536`
(2048 MB is SQL Server's recommended minimum; it still starts lower).

## Design decisions

| Decision | Why | Alternatives considered |
| --- | --- | --- |
| HDFS as the data lake | Named in the brief, and already familiar from the Big Data course | MinIO / S3, ADLS |
| Spark **standalone** instead of YARN | One master + one worker is enough for a 10M-row sample and saves about 2 GB of RAM on a laptop | YARN with 5 NodeManagers (course setup) |
| One datanode, replication 1 | Single machine, so extra replicas add memory but no real safety | 3+ datanodes |
| Kafka in KRaft mode | No ZooKeeper container to run | Kafka + ZooKeeper, Redpanda |
| SQL Server 2022 **Developer** | Warehouse required by the brief; Developer edition is free and full-featured | PostgreSQL |
| dbt (dbt-sqlserver) | Modular SQL, built-in tests, lineage docs | Stored procedures, SSIS |
| Airflow 2.11 | Same Airflow line as the course; lighter than Airflow 3 (fewer containers) | Prefect, Dagster, Airflow 3 |
| Airflow is the Spark driver | Airflow runs `spark-submit` in client mode, so no SSH setup is needed | SSH into a Spark node (course setup) |
| Hive optional | Not needed by the warehouse path; on demand for ad-hoc SQL over the lake | Always on |
| Quarantine instead of drop | Bad rows stay visible and countable with a reason; the error rate becomes a metric | Drop bad rows, fail the whole day |
| Unknown columns kept in `_extra` | A new column in the source never breaks the pipeline and is never lost; it can be promoted to a real column later | Fail on schema change, drop unknown columns |
| Silver as Parquet partitioned by day | Columnar and typed, and a day can be replaced on rerun (idempotent) | Delta Lake (needs extra jars; may come with the streaming day) |
| Star schema with one event-level fact | The dashboard questions are about funnel steps, categories and time, all of which are attributes of a single event | One wide table, snowflake (separate category dimension) |
| Incremental fact by day (delete + insert) | Each Airflow run only touches its own day, and a rerun gives the same result | Full rebuild each run (slow at 10M rows), MERGE |
| Dimensions rebuilt each run, SCD type 1 | Small tables; the dashboard needs current brand/category | SCD type 2 with dbt snapshots |
| Own `value_between` test instead of dbt packages | `dbt deps` would need internet in the container; one small macro is enough | dbt_utils / dbt_expectations, Great Expectations |
| Incremental dims and sessions (recompute only touched keys) | The run time no longer grows with the data, and the result equals a full rebuild | Full rebuild every run (day 4 version, kept as the "before" measurement) |
| Run history in SQL Server (`ops.*`) | Metrics, dbt results and timings sit next to the data and can go into Power BI | Prometheus + Grafana (more containers) |
| Streaming (of streaming / CDC / lakehouse) | The data is a click stream, so a live path fits it best; Kafka is already in the stack | CDC from SQL Server, Delta Lake |
| Micro-batches with `foreachBatch` | Lets one batch write Parquet, quarantine rows and an idempotent SQL Server transaction together | Separate streaming sinks per output |
| Producer replays real October rows | Realistic values and mix of events without a second dataset | Random fake events |
| Power BI imports small `bi` views | Measures stay simple, refresh takes seconds, and the logic is tested in dbt instead of hidden in DAX | DirectQuery on the 10M-row fact, logic in Power Query |
| Power BI project (PBIP) generated by a script | Text files that git can diff, and they can be rebuilt with one command | A binary `.pbix` file built by hand |
| A second dashboard in Streamlit | Runs inside Docker with the rest (the one-command rule), works on any OS, and shows the live stream | Power BI only (Windows only, outside the stack), Superset (much heavier) |
| All secrets in `.env` | Never hardcoded; `.env` is git-ignored | Azure Key Vault (planned extra) |

## Challenges and how they were solved

| Challenge | What happened | Solution |
| --- | --- | --- |
| A 42M-row file on a 16 GB laptop | The full month does not fit next to 10 services | Sample **by user** (`xxhash64(user_id) mod 4 = 0`). This keeps 25% of users with all their events, so funnel rates stay true. A random sample of rows would break sessions. Docker gets 8 GB, and every service has a memory limit (see [Memory budget](#memory-budget)) |
| HDFS stuck after a restart | Deadlock: the namenode's health check waited for it to leave safe mode, the namenode waited for the datanode, and the datanode waited for the health check | The health check now asks only "is the namenode answering?" The init job is the one that waits for safe mode to end (day 2 fix) |
| Each day got slower (1:05 → 2:16 over the month) | dbt rebuilt every gold table from all events on every run | Incremental gold (`delete+insert` on touched keys). dbt per day −53% on average, −65% for the slowest day. Same checksums as a full rebuild ([docs/performance.md](docs/performance.md)) |
| A new column in an incremental table | `dim_product` needed `latest_event_ts`, and the existing table did not have it | `on_schema_change='append_new_columns'` plus a `has_column()` macro, so the first run after the change still works |
| The "before" timings were overwritten | A second snapshot used the same label | Restored from Airflow's own task history. The restore writes only when the numbers match the originals exactly. The snapshot DAG now refuses to overwrite a saved label |
| Zero bad rows in the real data | The source is machine-generated, so the quarantine looked untested | Unit test per rule, plus `rees46_quality_demo`: a fake day with 8 bad rows, 3 duplicates and a new column |
| Cart events incomplete in the source | Some categories have more purchases than carts | Documented ([docs/data.md](docs/data.md#known-data-issues)). The dashboards compare categories by view to purchase rate |
| Streaming after a crash | A restart must not lose or double-count events | Spark checkpoint for Kafka offsets, plus the `batch_id` check in the same SQL transaction. Proved on the real PC: 6,000 events sent while stopped, exactly 6,000 counted |
| Power BI cannot run in Docker or on Linux | The one-command rule and CI need text files, not a binary `.pbix` | The report is a Power BI project generated by a script and tested in CI. A Streamlit dashboard runs inside the stack as well |

## Project structure

```
.github/workflows/ci.yml  CI: ruff + pytest (local Spark), dbt parse, compose check, Power BI in sync
airflow/dags/          DAGs: platform_smoke_test, rees46_prepare_landing, rees46_daily_pipeline,
                       rees46_perf_snapshot, rees46_perf_restore_before, rees46_quality_demo (+ _cleanup),
                       rees46_alert_test, rees46_stream_producer
airflow/dags/common/   shared DAG code (Telegram alert callback, metrics)
jobs/                  Spark and Python jobs; jobs/common = Spark session, JDBC, HDFS, logging helpers;
                       jobs/ingest = raw ingestion; jobs/silver = cleaning rules (unit-tested);
                       jobs/stream = Kafka producer and Structured Streaming job; jobs/bi_check.py
dbt/                   dbt project: staging views, gold star schema, bi views, seeds, tests, exposures
powerbi/               Power BI project (REES46.pbip) and its generator build_pbip.py
docker/                Dockerfiles (Spark, Airflow, Hive, dashboard), Hadoop config, SQL Server init script
docs/                  data.md (sources, licence, sampling), erd.md, lineage.md, performance.md,
                       powerbi.md, runbook.md, img/architecture.png; dbt_docs.html is generated
scripts/               spark_submit.sh; day6.ps1, day7.ps1, check_all.ps1, setup_alerts.ps1, github_check.ps1 (one command, PASS/FAIL)
sql/hive/              optional Hive tables over raw, silver and stream
tests/                 pytest unit tests (46)
requirements*.txt      Python packages: code (requirements.txt), tests + lint (-dev), dbt (-dbt)
data/                  local downloads and landing files (git-ignored)
```

## Tests and CI

| Check | Run it locally | In CI |
| --- | --- | --- |
| Unit tests (46): quality rules, schema evolution, sampling, ingestion, streaming, dbt results, Power BI fields | `docker compose exec spark-master python -m pytest -q` | job `tests` (Python 3.11, Java 17) |
| Lint | `ruff check .` | job `tests` |
| dbt project compiles | `dbt parse` | job `dbt` (no database needed) |
| dbt data tests on the real data | `scripts\check_all.ps1` (or every daily run) | not in CI (needs the warehouse) |
| Compose file, no `.env` committed, Power BI project in sync | `docker compose config -q` | job `stack` |

CI was run step by step in a clean environment before delivery. It runs on GitHub after the first push.

To push, run `powershell -ExecutionPolicy Bypass -File scripts\github_check.ps1` first. It checks every commit in the history:

- no `.env` file
- no data files
- none of the passwords or tokens from your `.env`

When everything is PASS, it prints the push commands: create a **private** empty repository, then `git remote add origin <url>`, then `git push -u origin main --tags`.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `sqlserver` keeps restarting | The SA password in `.env` is too weak (needs upper, lower, digit, symbol, 8+ chars). Fix it, then `docker compose down -v` and start again. |
| A Spark task hangs on "Initial job has not accepted any resources" | The worker has less memory than `SPARK_EXECUTOR_MEMORY`. Keep `SPARK_WORKER_MEMORY` ≥ executor memory. |
| Airflow login fails | The user is created only on the first start. Reset with `docker compose down -v` or create one: `docker compose exec airflow-webserver airflow users create ...` |
| `raw_to_silver` fails with `Silver events for ... are empty` | That day has no raw file in HDFS. Check that `ingest_events` succeeded for the same day. |
| `dbt_build` fails | Open the task log: the failing test is named there. Its bad rows are in `rees46_dw.dq_failures.<test name>`. |
| Port already in use | Change the port in `.env` (for example `AIRFLOW_PORT=8091`). |

## Roadmap

| Day | Goal |
| --- | --- |
| 1 | One-command environment ✅ |
| 2 | Ingestion: REES46 sample + Frankfurter API to HDFS raw ✅ |
| 3 | Silver: cleaning, quarantine, schema evolution, unit tests ✅ |
| 4 | Warehouse: incremental load to SQL Server, dbt star schema + tests, ERD ✅ |
| 5 | Monitoring (dbt results, quality view, alert test), quarantine demo, performance before/after ✅ |
| 6 | Streaming: Kafka producer + Spark Structured Streaming ✅ |
| 7 | Power BI + Streamlit dashboards, dbt docs lineage, performance before/after ✅ |
| 8 | CI (GitHub Actions), requirements, full README, runbook, `check_all.ps1` ✅ |
| 9 | Demo rehearsal; extras (Azure + Terraform, SSIS comparison) if time allows |
