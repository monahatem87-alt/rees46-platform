# REES46 eCommerce Data Platform

A data engineering graduation project: an end-to-end pipeline that takes raw
eCommerce behaviour events (view, cart, purchase), lands them in an HDFS data
lake, cleans them with Spark, models them as a star schema in SQL Server with
dbt, and serves them to a Power BI dashboard. Airflow orchestrates every step,
and a Kafka stream replays live events.

> Status: **Day 2 of 9** — one-command environment (day 1) and daily raw
> ingestion into HDFS with metrics and watermarks (day 2).

## The business problem

An online multi-category store wants to know where shoppers drop out of the
buying journey and what drives revenue. The pipeline answers three questions:

1. **Funnel:** what share of views turn into carts, and of carts into
   purchases, and how does that differ by category?
2. **Revenue drivers:** which brands and categories bring the most revenue?
3. **Timing and missed demand:** at which hours and days do people buy, and
   which products are viewed a lot but rarely bought?

## Architecture

```
 REES46 CSV (Kaggle) ─┐
 Frankfurter API ─────┼─► HDFS raw ─► Spark ─► HDFS silver ─► Spark ─► SQL Server staging ─► dbt ─► SQL Server gold ─► Power BI
 Kafka (rees46.events)┘        (Bronze)         (Silver)   └─► quarantine        (star schema + tests)
                         ▲ every step is scheduled, retried and alerted by Airflow (Telegram on failure)
```

| Layer | Where | Built by |
| --- | --- | --- |
| Raw / Bronze | HDFS `/data/rees46/raw` | ingestion scripts |
| Silver | HDFS `/data/rees46/silver` (Parquet) | Spark |
| Quarantine | HDFS `/data/rees46/quarantine` + SQL `quarantine` schema | Spark |
| Gold | SQL Server `rees46_dw.gold` (star schema) | dbt |
| Ops | SQL Server `rees46_dw.ops` (metrics, watermarks) | every job |

## Services

| Service | What it does | URL / port on your PC |
| --- | --- | --- |
| namenode, datanode | HDFS data lake | http://localhost:9870 |
| spark-master, spark-worker | Spark 3.5 standalone cluster | http://localhost:8081 |
| kafka | Kafka 3.9 in KRaft mode (no ZooKeeper) | localhost:29092 |
| sqlserver | SQL Server 2022 Developer (the warehouse) | `localhost,14330` in SSMS (SQL Server Authentication, user `dw_etl` or `sa`) |
| airflow-webserver, airflow-scheduler, postgres | Airflow 2.11 (LocalExecutor) | http://localhost:8090 |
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
| **Total idle** | **about 3.6 GB** (about 6 GB while a Spark job runs) |

All limits live in `.env`. On a machine with less memory, lower
`SPARK_WORKER_MEMORY` to `1g` and `SQLSERVER_MEMORY_LIMIT_MB` to `1536`
(2048 MB is SQL Server's recommended minimum; it still starts lower).

## Design decisions (so far)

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
| All secrets in `.env` | Never hardcoded; `.env` is git-ignored | Azure Key Vault (planned extra) |

## Project structure

```
airflow/dags/          DAGs (platform_smoke_test now; the pipeline DAGs next)
airflow/dags/common/   shared DAG code (Telegram alert callback)
jobs/                  Spark jobs; jobs/common has the session, JDBC and JSON logging helpers
dbt/                   dbt project (profiles read credentials from env)
docker/                Dockerfiles, Hadoop config, SQL Server init script
scripts/spark_submit.sh   submits a job from Airflow to the Spark cluster
docs/data.md           sources, licences and sampling method
tests/                 pytest unit tests
data/                  local downloads (git-ignored)
```

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `sqlserver` keeps restarting | The SA password in `.env` is too weak (needs upper, lower, digit, symbol, 8+ chars). Fix it, then `docker compose down -v` and start again. |
| A Spark task hangs on "Initial job has not accepted any resources" | The worker has less memory than `SPARK_EXECUTOR_MEMORY`. Keep `SPARK_WORKER_MEMORY` ≥ executor memory. |
| Airflow login fails | The user is created only on the first start. Reset with `docker compose down -v` or create one: `docker compose exec airflow-webserver airflow users create ...` |
| Port already in use | Change the port in `.env` (for example `AIRFLOW_PORT=8091`). |

## Roadmap

| Day | Goal |
| --- | --- |
| 1 | One-command environment ✅ |
| 2 | Ingestion: REES46 sample + Frankfurter API to HDFS raw ✅ |
| 3 | Silver: cleaning, quarantine, schema evolution, unit tests |
| 4 | Warehouse: incremental load to SQL Server, dbt star schema + tests, ERD |
| 5 | Airflow pipeline DAG, Telegram alerts, JSON logs, metrics table |
| 6 | Streaming: Kafka producer + Spark Structured Streaming |
| 7 | Power BI dashboard, dbt docs lineage, performance before/after |
| 8 | CI (GitHub Actions), full README, runbook |
| 9 | Demo rehearsal; extras (Azure + Terraform, SSIS comparison) if time allows |
