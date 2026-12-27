# The project story: REES46 eCommerce Data Platform

Data Engineering graduation project (Data Pill), by Mona Abdel Aziz, December 2026.

This page tells the story of the project from the first container to the final check, with every
screenshot taken on the real laptop along the way. The code and all other documents are in this
repository: start from the [README](../README.md).

**Also available:** the [presentation (PDF)](REES46_presentation.pdf) and this page as a
[PDF](REES46_project_story.pdf).

**Contents**

1. [In one minute](#1-in-one-minute)
2. [The data and the three questions](#2-the-data-and-the-three-questions)
3. [The architecture](#3-the-architecture)
4. [The build, day by day, with screenshots](#4-the-build-day-by-day-with-screenshots)
5. [The answers to the three questions](#5-the-answers-to-the-three-questions)
6. [Results in numbers](#6-results-in-numbers)
7. [How to review the project](#7-how-to-review-the-project)

---

## 1. In one minute

An online store records every time a shopper **views** a product, **adds it to the cart** or
**buys** it. This project builds a complete data platform that turns those raw events into answers:

- raw files land in an **HDFS data lake** (bronze), are cleaned by **Spark** into Parquet (silver),
  are loaded into **SQL Server**, and are modelled by **dbt** into a star schema (gold);
- **Airflow** runs every step for each day, with retries, failure alerts to **Telegram**,
  and metrics in SQL Server;
- bad rows go to a **quarantine** table with a reason, and **48 dbt tests** check the warehouse;
- a **Kafka** stream with **Spark Structured Streaming** processes live events, and a crash test
  proves nothing is lost or counted twice;
- **Power BI** and a **Streamlit** dashboard answer three business questions;
- the whole platform (14 containers) starts with **one command**, `docker compose up -d`, on a
  16 GB laptop, and **GitHub Actions** checks every push.

| Measure | Value |
| --- | --- |
| Events in the warehouse | **10,598,386** (October 2019, 25% of users) |
| Purchases / revenue | 185,991 purchases, **$57.3 M** |
| View to purchase rate | **1.83%** of views; **6.82%** of sessions end in a purchase |
| Daily runs | 31 of 31 green, 7 tasks each |
| Tests | 48 dbt data tests, 46 unit tests, CI green |
| Faster after tuning | dbt per day **−53%** on average, **−65%** on the slowest day |
| Streaming | 18,000 live events, average latency **8.86 s**, crash test exact (6,000 of 6,000) |

## 2. The data and the three questions

**Source:** [REES46 eCommerce behavior data](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
(Kaggle), file `2019-Oct.csv`: about 42 million events, 5.3 GB. The licence is "Data files ©
Original Authors", so the data is used for study only and **is not in this repository**;
[docs/data.md](data.md) explains how to download it.

**Sampling by user.** The full month does not fit next to 14 services on a 16 GB laptop, so the
pipeline keeps 25% of the users **with all their events** (`xxhash64(user_id) mod 4 = 0`).
A random sample of rows would cut shopping journeys in half and make the funnel rates wrong;
a sample of whole users keeps them true. Result: 10.6 million events.

**Second source:** daily USD to EUR/GBP exchange rates from the
[Frankfurter API](https://frankfurter.dev) (REST, batch). **Third source:** a Kafka stream that
replays real October events as live traffic.

**The three business questions**

1. **Funnel:** where do shoppers drop off between viewing and buying, and how does it differ by category?
2. **Revenue drivers:** which categories and brands bring the revenue?
3. **Timing and missed demand:** when do people buy, and which popular products do not sell?

## 3. The architecture

![Architecture](img/architecture.png)

| Layer | Tool | What happens |
| --- | --- | --- |
| Ingestion | Airflow + Python | daily CSV files and the exchange-rate API land in HDFS **raw** as they are |
| Bronze → Silver | Spark | schema check, 8 rejection rules, duplicates removed, Parquet per day; bad rows to **quarantine** |
| Silver → Warehouse | Spark → SQL Server | the day is loaded into `staging` (delete + insert, so a rerun is safe) |
| Gold | dbt | star schema: `fct_events`, `fct_sessions`, 4 dimensions, daily aggregates; 48 tests |
| Serving | SQL views `bi.*` | one small view per dashboard visual |
| Streaming | Kafka → Spark Structured Streaming | live events every 10 s into SQL Server, with their own quarantine |
| Operations | `ops.*` tables, Telegram | run metrics, test results, run times, failure alerts |

More: [data lineage](lineage.md), [star schema (ERD)](erd.md), [design decisions](../README.md#design-decisions).

## 4. The build, day by day, with screenshots

All screenshots below were taken on the real laptop (Windows, Docker Desktop with 8 GB), not in a
test environment.

### Day 1: the platform starts with one command

The project folder, the settings file (`.env`, never committed) and Docker. One command starts
HDFS, Spark, Kafka, SQL Server and Airflow, and a smoke-test DAG proves they can talk to each other.

![Project folder](screenshots/day1/01_project_folder.png)
*Project folder structure.*

![Docker ready](screenshots/day1/02_docker_ready.png)
*Settings created, Docker ready (10 GB RAM, 6 CPUs).*

![All services started](screenshots/day1/03_docker_compose_up_all_services.png)
*All services started with one command.*

![Smoke test green](screenshots/day1/04_airflow_smoke_test_all_green.png)
*Airflow `platform_smoke_test`: 5 of 5 tasks green (HDFS, Kafka, SQL Server, a Spark job, dbt).*

### Day 2: loading the real data

The Kaggle file goes into the project, Spark samples it into one folder per day, and the daily
pipeline ingests each day into HDFS together with that day's exchange rates.

![Kaggle licence](screenshots/day2/01_kaggle_dataset_license.png)
*The Kaggle dataset page and its licence ("Data files © Original Authors").*

![Day 2 files](screenshots/day2/02_day2_files_and_settings.png)
*Day 2 files installed and the data settings added.*

![Stack updated](screenshots/day2/03_day2_compose_up.png)
*The updated stack started.*

![Airflow DAGs](screenshots/day2/04_airflow_dags_list.png)
*Airflow with the 3 project DAGs.*

![Smoke test again](screenshots/day2/05_smoke_test_after_update.png)
*Smoke test green again after the update.*

![Source file](screenshots/day2/06_source_file_in_project.png)
*`2019-Oct.csv` (5.28 GB) in `data/source` (ignored by git).*

![Sampling done](screenshots/day2/07_prepare_landing_success.png)
*Spark sampled the 42-million-row file into daily files in 1 min 57 s.*

### Day 3: cleaning into the silver layer

Spark checks every row against 8 rules, removes duplicates, keeps unknown new columns in an
`_extra` field (schema evolution), and writes Parquet per day.

![First days green](screenshots/day3/01_daily_pipeline_first_days_green.png)
*Daily pipeline: the first October days green through `raw_to_silver`.*

![14 days green](screenshots/day3/02_daily_pipeline_14_days_green.png)
*14 October days loaded and cleaned, all green.*

![Pipeline graph](screenshots/day3/03_daily_pipeline_graph.png)
*The daily pipeline's task graph.*

### Day 4: the SQL Server warehouse and the star schema

Two new tasks load each day into SQL Server and run dbt, which builds the gold star schema and
tests it. All 31 days of October were processed.

![Day 4 install](screenshots/day4/01_day4_compose_up.png)
*Day 4 files installed, stack started from VS Code.*

![Services healthy](screenshots/day4/02_all_services_healthy_vscode.png)
*All services healthy; the one-shot setup containers show `Exited (0)`.*

![7 tasks](screenshots/day4/03_daily_pipeline_7_tasks_16_days_green.png)
*The daily pipeline with 7 tasks (SQL Server load and dbt), first 16 October days green.*

![SSMS connected](screenshots/day4/04_ssms_connected_rees46_dw.png)
*SQL Server Management Studio connected to the project's SQL Server (`localhost,14330`).*

![Warehouse tables](screenshots/day4/05_ssms_star_schema_tables.png)
*Warehouse tables: gold star schema, staging, quarantine, ops and `dq_failures` (stored test failures).*

![31 days green](screenshots/day4/06_daily_pipeline_31_days_green.png)
*All 31 October days green with 7 tasks; mean run 1 min 20 s.*

![10.6 M events](screenshots/day4/07_ssms_10_6m_events_31_days.png)
*`gold.fct_events`: **10,598,386 events over 31 days**, 0 rejected rows.*

### Day 5: data quality, monitoring and performance

The first business result, run-time measurements before and after tuning, a daily quality
history, a quarantine demonstration with deliberately broken rows, and a test of the failure alert.

![Funnel by category](screenshots/day5/01_ssms_funnel_by_category.png)
*First business result: views, carts, purchases and revenue by category.*

![7 DAGs](screenshots/day5/02_airflow_7_dags.png)
*Airflow lists all 7 DAGs after installing the day 5 files.*

![Perf snapshot](screenshots/day5/03_perf_snapshot_before_green.png)
*The "before" run times saved by `rees46_perf_snapshot`.*

![Perf before](screenshots/day5/04_ssms_perf_before.png)
*"Before" run times: whole run 88.63 s on average, `dbt_build` 36.34 s (12.41 to 64.87 s).*

![Rerun with incremental gold](screenshots/day5/05_october_rerun_31_days_green.png)
*October rerun with incremental gold: all 31 days green, longest day 1 min 27 s (was 2 min 16 s).*

![Daily quality](screenshots/day5/06_ssms_daily_quality.png)
*Daily quality history: rows in and out, duplicates removed, 41 dbt tests passed per day, 0 failed.*

![Quality demo](screenshots/day5/07_quality_demo_green.png)
*Quarantine demo: bad rows on a fake day, all 3 tasks green.*

![Quarantine 8 reasons](screenshots/day5/08_ssms_quarantine_8_reasons.png)
*Quarantine: 8 bad rows, each caught by a different rule.*

![Alert test](screenshots/day5/09_alert_test_failed_on_purpose.png)
*Failure alert test: this task fails on purpose.*

### Day 6: live events with Kafka and Spark Structured Streaming

A producer replays a real October day into Kafka; a Spark Structured Streaming job cleans the
events and updates per-minute numbers in SQL Server every 10 seconds. The script stops the job
in the middle, sends 6,000 events while it is down, and starts it again.

![Streaming pass](screenshots/day6/01_day6_streaming_pass.png)
*18,000 live events, 39 rejected with their reason, crash test passed: exactly 6,000 new events,
nothing lost and nothing counted twice.*

![Perf by day](screenshots/day6/02_ssms_perf_by_day_before_after.png)
*Run times per day before and after incremental gold: dbt on October 20 went from 42.98 s to 16.72 s.*

### Day 7: dashboards and lineage

SQL views shaped for each visual, a Streamlit dashboard that runs inside Docker, and a Power BI
report generated as a Power BI project (text files that git can track).

![Day 7 pass](screenshots/day7/01_day7_pass.png)
*Dashboard views, dbt docs and the Streamlit dashboard: all PASS.*

![Streamlit funnel](screenshots/day7/02_streamlit_funnel.png)
*Streamlit, question 1: 6.82% of 2.3 M sessions end in a purchase.*

![Streamlit funnel table](screenshots/day7/03_streamlit_funnel_table.png)
*Streamlit: funnel numbers per category.*

![Streamlit revenue drivers](screenshots/day7/04_streamlit_revenue_drivers.png)
*Streamlit, question 2: top categories and brands by revenue.*

![Streamlit revenue per day](screenshots/day7/05_streamlit_revenue_per_day.png)
*Streamlit, question 2: revenue per day in October.*

![Streamlit heatmap](screenshots/day7/06_streamlit_purchase_heatmap.png)
*Streamlit, question 3: purchases by weekday and hour (UTC).*

![Streamlit missed demand](screenshots/day7/07_streamlit_missed_demand.png)
*Streamlit, question 3: much-viewed products with no purchases.*

![Streamlit quality](screenshots/day7/08_streamlit_quality_performance.png)
*Streamlit: 7,476 duplicates removed, 1,271 dbt test runs passed, 0 failed, run times before and after.*

![Streamlit quality per day](screenshots/day7/09_streamlit_quality_per_day.png)
*Streamlit: data quality per day.*

![Power BI funnel](screenshots/day7/10_powerbi_page1_funnel.png)
*Power BI, page 1: the funnel and the 6 headline numbers.*

![Power BI revenue](screenshots/day7/11_powerbi_revenue_drivers.png)
*Power BI, page 2: revenue by category, brand and day.*

![Power BI timing](screenshots/day7/12_powerbi_timing_missed_demand.png)
*Power BI, page 3: purchases by weekday and hour, and missed demand.*

![Power BI quality](screenshots/day7/13_powerbi_quality_performance.png)
*Power BI, page 4: data quality and run times before and after.*

### Day 8: alerts, final check and GitHub

Real failure alerts to Telegram, one script that checks the whole project, and the code on
GitHub with automatic checks on every push.

![Alerts setup](screenshots/day8/01_alerts_setup_pass.png)
*Telegram failure alerts set up: all 6 checks PASS.*

![Telegram alert](screenshots/day8/02_telegram_failure_alert.png)
*A real "Pipeline failed" alert received in Telegram, with a link to the task's log.*

![Final check part 1](screenshots/day8/03_final_check_part1.png)
*Final check: stack, 9 DAGs, unit tests, 48 dbt tests (all passed).*

![Final check pass](screenshots/day8/04_final_check_pass.png)
*Final check: dashboard data and summary, 6 of 6 PASS.*

![GitHub push](screenshots/day8/05_github_push.png)
*The project pushed to GitHub: `main` and one tag per day (`day1` … `day8`).*

![GitHub Actions](screenshots/day8/06_github_actions_ci.png)
*GitHub Actions: both CI runs green (lint, unit tests, dbt parse, Docker Compose config, Power BI files in sync).*

## 5. The answers to the three questions

**1. Funnel.** Of 2.3 million sessions, **6.82% end in a purchase**; overall, **1.83% of product
views turn into a purchase**. Electronics converts best (2.8%), apparel and country_yard worst
(under 0.6%). Cart events are incomplete in the source for some categories (apparel: 13 carts but
2,014 purchases), so categories are compared by view to purchase, and this is noted on the
dashboards ([docs/data.md](data.md#known-data-issues)).

**2. Revenue drivers.** Electronics brings about $44 M of the $57.3 M, mostly smartphones;
Apple and Samsung are the top brands by far.

**3. Timing and missed demand.** Purchases peak between about 05:00 and 11:00 UTC on every
weekday and are lowest at night. Some products are viewed more than 1,000 times without a single
purchase in the sample (for example a Samsung and a Xiaomi smartphone, an Acer desktop): candidates
for a price, stock or product-page check.

## 6. Results in numbers

**Data quality**

| Check | Result |
| --- | --- |
| Rows in → clean rows | 10,605,862 → 10,598,386 |
| Duplicates removed | 7,476 |
| Rows in quarantine (real data) | 0, because the source is machine-generated; the 8 rules are proven by unit tests and by the demo day (8 bad rows, 8 reasons) |
| dbt tests | 48 tests, 41 per daily run, 0 failures in October |

**Performance, before and after incremental gold** ([details](performance.md))

| Task | Before (avg) | After (avg) | Change |
| --- | --- | --- | --- |
| `dbt_build` per day | 36.34 s | 17.14 s | **−53%** |
| `dbt_build`, slowest day | 64.87 s | 22.47 s | **−65%** |
| Whole daily run | 88.63 s | 71.42 s | **−19%** |

**Streaming** (`scripts\day6.ps1` on the real laptop)

| Measure | Value |
| --- | --- |
| Events processed | 18,000 in 5 micro-batches (every 10 s) |
| Rejected to the stream quarantine | 39 (4 reasons, broken on purpose by the producer) |
| Average latency, Kafka to SQL Server | 8.86 s (slowest batch 20.26 s) |
| Crash test | 6,000 sent while the job was stopped, exactly 6,000 processed after the restart |

**Engineering:** 46 unit tests (pytest), lint (ruff), GitHub Actions CI with 3 jobs, all secrets
in `.env` (ignored by git), one tag per day of work.

## 7. How to review the project

**Without running anything:** this page, the [presentation](REES46_presentation.pdf), the
[README](../README.md) (requirements map, design decisions, challenges), and the code:

| What | Where |
| --- | --- |
| Airflow DAGs | [`airflow/dags/`](../airflow/dags/) |
| Spark jobs (batch and streaming) | [`jobs/`](../jobs/), streaming in [`jobs/stream/`](../jobs/stream/) |
| dbt models and tests | [`dbt/models/`](../dbt/models/) |
| Warehouse setup (schemas, quarantine, ops) | [`docker/sqlserver/init.sql`](../docker/sqlserver/init.sql) |
| Power BI project and Streamlit dashboard | [`powerbi/`](../powerbi/), [docs/powerbi.md](powerbi.md) |
| Unit tests and CI | [`tests/`](../tests/), [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) |
| One-command scripts per day | [`scripts/`](../scripts/) |
| Lineage, ERD, performance, runbook | [lineage](lineage.md), [ERD](erd.md), [performance](performance.md), [runbook](runbook.md) |

**Running it** (Windows with Docker Desktop, 8 GB for Docker):

1. Copy `.env.example` to `.env` and set the passwords.
2. Download `2019-Oct.csv` from Kaggle into `data/source/` ([docs/data.md](data.md)).
3. `docker compose up -d --build`, then follow the README's "Day 2" to "Day 7" sections, or run
   the one-command scripts `scripts\day6.ps1` and `scripts\day7.ps1` after the batch load.
4. `scripts\check_all.ps1` checks everything and prints PASS or FAIL.

**The streaming part:** the code is in [`jobs/stream/`](../jobs/stream/) (producer and Spark job)
and the DAG `rees46_stream_producer`. With the stack running, `scripts\day6.ps1` starts the
streaming job, sends live events, runs the crash test and prints PASS or FAIL in about 5 minutes;
README section "Day 6" does the same step by step. The results on the real laptop are in the day 6
screenshot above and in [docs/performance.md](performance.md#streaming-path-real-pc-scriptsday6ps1-27-december-2026).
