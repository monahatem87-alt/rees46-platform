# Screenshots index

| File | Shows | Date |
|---|---|---|
| day1/01_project_folder.png | Project folder structure | 2026-12-23 |
| day1/02_docker_ready.png | Settings created, Docker ready (10 GB RAM, 6 CPUs) | 2026-12-23 |
| day1/03_docker_compose_up_all_services.png | All services started with one command | 2026-12-23 |
| day1/04_airflow_smoke_test_all_green.png | Airflow platform_smoke_test, 5 of 5 tasks green | 2026-12-23 |
| day2/01_kaggle_dataset_license.png | Kaggle dataset page and licence (Data files © Original Authors) | 2026-12-23 |
| day2/02_day2_files_and_settings.png | Day 2 files installed and data settings added | 2026-12-23 |
| day2/03_day2_compose_up.png | Updated stack started | 2026-12-23 |
| day2/04_airflow_dags_list.png | Airflow with the 3 project DAGs | 2026-12-23 |
| day2/05_smoke_test_after_update.png | Smoke test green again after the update | 2026-12-23 |
| day2/06_source_file_in_project.png | 2019-Oct.csv (5.28 GB) in data/source | 2026-12-23 |
| day2/07_prepare_landing_success.png | Spark sampled the 42M-row file into daily files in 1 min 57 s | 2026-12-23 |
| day3/01_daily_pipeline_first_days_green.png | Daily pipeline: first October days green through raw_to_silver | 2026-12-23 |
| day3/02_daily_pipeline_14_days_green.png | 14 October days loaded and cleaned, all green | 2026-12-23 |
| day3/03_daily_pipeline_graph.png | Daily pipeline task graph | 2026-12-23 |
| day4/01_day4_compose_up.png | Day 4 files installed, stack started from VS Code | 2026-12-24 |
| day4/02_all_services_healthy_vscode.png | All services healthy, init containers Exited (0) | 2026-12-24 |
| day4/03_daily_pipeline_7_tasks_16_days_green.png | Daily pipeline with 7 tasks (SQL Server load and dbt), first 16 October days green | 2026-12-24 |
| day4/04_ssms_connected_rees46_dw.png | SSMS connected to the project's SQL Server (localhost,14330) | 2026-12-24 |
| day4/05_ssms_star_schema_tables.png | Warehouse tables: gold star schema, staging, quarantine, ops, dq_failures | 2026-12-24 |
| day4/06_daily_pipeline_31_days_green.png | All 31 October days green with 7 tasks, mean run 1 min 20 s | 2026-12-24 |
| day4/07_ssms_10_6m_events_31_days.png | gold.fct_events: 10,598,386 events over 31 days, 0 rejected rows | 2026-12-24 |
| day5/01_ssms_funnel_by_category.png | First business result: views, carts, purchases and revenue by category (October) | 2026-12-27 |
| day5/02_airflow_7_dags.png | Airflow lists all 7 DAGs after installing the day 5 files | 2026-12-27 |
| day5/03_perf_snapshot_before_green.png | "Before" run times saved by rees46_perf_snapshot | 2026-12-27 |
| day5/04_ssms_perf_before.png | "Before" run times: whole run avg 88.63 s, dbt_build avg 36.34 s (12.41 to 64.87 s) | 2026-12-27 |
| day5/05_october_rerun_31_days_green.png | October rerun with incremental gold: all 31 days green, longest day 1 min 27 s (was 2 min 16 s) | 2026-12-27 |
| day5/06_ssms_daily_quality.png | Daily quality history: rows in and out, duplicates removed, 41 dbt tests passed per day, 0 failed (first 19 days visible) | 2026-12-27 |
| day5/07_quality_demo_green.png | Quarantine demo: bad rows on a fake day, all 3 tasks green | 2026-12-27 |
| day5/08_ssms_quarantine_8_reasons.png | Quarantine: 8 bad rows, each caught by a different rule | 2026-12-27 |
| day5/09_alert_test_failed_on_purpose.png | Failure alert test: this task fails on purpose | 2026-12-27 |
| day6/01_day6_streaming_pass.png | Kafka + Spark streaming: 18,000 live events, 39 rejected, crash test passed with nothing lost or counted twice | 2026-12-27 |
| day6/02_ssms_perf_by_day_before_after.png | Run times per day before and after incremental gold (first 20 days visible): dbt on October 20 went from 42.98 s to 16.72 s | 2026-12-27 |
| day7/01_day7_pass.png | Day 7: dashboard views, dbt docs and Streamlit dashboard all PASS (10,598,386 events, 185,991 purchases, $57.3M revenue) | 2026-12-27 |
| day7/02_streamlit_funnel.png | Streamlit dashboard, question 1: 6.82% of 2.3M sessions end in a purchase | 2026-12-27 |
| day7/03_streamlit_funnel_table.png | Streamlit dashboard, funnel numbers per category | 2026-12-27 |
| day7/04_streamlit_revenue_drivers.png | Streamlit dashboard, question 2: top categories and brands by revenue | 2026-12-27 |
| day7/05_streamlit_revenue_per_day.png | Streamlit dashboard, question 2: revenue per day in October | 2026-12-27 |
| day7/06_streamlit_purchase_heatmap.png | Streamlit dashboard, question 3: purchases by weekday and hour (UTC) | 2026-12-27 |
| day7/07_streamlit_missed_demand.png | Streamlit dashboard, question 3: much-viewed products with no purchases in the sample | 2026-12-27 |
| day7/08_streamlit_quality_performance.png | Streamlit dashboard: 7,476 duplicates removed, 1,271 dbt tests passed, 0 failed, run times before and after | 2026-12-27 |
| day7/09_streamlit_quality_per_day.png | Streamlit dashboard: data quality per day | 2026-12-27 |
| day7/11_powerbi_revenue_drivers.png | Power BI report, question 2: revenue by category, brand and day | 2026-12-27 |
| day7/12_powerbi_timing_missed_demand.png | Power BI report, question 3: purchases by weekday and hour, missed demand | 2026-12-27 |
| day7/13_powerbi_quality_performance.png | Power BI report: data quality and run times before and after | 2026-12-27 |
| day8/01_alerts_setup_pass.png | Telegram failure alerts set up, all 6 checks PASS | 2026-12-27 |
| day8/02_telegram_failure_alert.png | Real "Pipeline failed" alert received in Telegram | 2026-12-27 |
| day8/03_final_check_part1.png | Final check: stack, 9 DAGs, 47 unit tests, 48 dbt tests | 2026-12-27 |
| day8/04_final_check_pass.png | Final check: dashboard data and summary, 6 of 6 PASS | 2026-12-27 |
| day7/10_powerbi_page1_funnel.png | Power BI page 1: funnel, all 6 headline cards working | 2026-12-27 |
| day8/05_github_push.png | Project pushed to GitHub: main + 8 day tags | 2026-12-27 |
| day8/06_github_actions_ci.png | GitHub Actions: both ci runs green | 2026-12-27 |
