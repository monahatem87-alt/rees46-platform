"""The daily REES46 pipeline. One run = one business day of October 2019.

catchup=True replays every day from start_date to end_date in order
(max_active_runs=1), so each run loads only its own day: incremental by design.
Day 2: raw ingestion. Day 3: silver (Spark). Day 4: SQL Server staging + dbt gold.
Day 5: dbt results and timings stored in ops.dbt_results; gold built incrementally.

  start -> [ingest_events, ingest_fx] -> raw_done -> raw_to_silver
        -> silver_to_warehouse -> dbt_build (seed, models, tests for the day)
"""
import logging
import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from common.alerts import notify_failure
from common.metrics import run_with_metrics
from jobs.common import dbt_results, warehouse
from jobs.ingest import events, fx


def _ingest_events(ds, **context):
    result = run_with_metrics("ingest_events", events.ingest_day, context, ds)
    warehouse.set_watermark("raw_events", ds)
    return result


def _ingest_fx(ds, **context):
    result = run_with_metrics("ingest_fx", fx.ingest_day, context, ds)
    warehouse.set_watermark("raw_fx", ds)
    return result


def _dbt_build(ds, **context):
    """dbt build for the run's day; every model and test result goes to ops.dbt_results.

    The results are saved also when dbt fails, then the task fails, so a broken test
    stops the run (and sends the alert) but its record is never lost."""
    log = logging.getLogger("dbt_build")
    started = warehouse.utcnow()
    cmd = [os.environ["DBT_BIN"], "build", "--vars", f'{{run_date: "{ds}"}}']
    proc = subprocess.Popen(cmd, cwd=os.environ["DBT_PROJECT_DIR"], stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True)
    for line in proc.stdout:
        log.info(line.rstrip())
    returncode = proc.wait()

    try:
        rows = dbt_results.load_run_results()
    except FileNotFoundError:
        rows = []
    dbt_results.save(context["run_id"], rows)
    summary = dbt_results.summarize(rows)
    status = "success" if returncode == 0 else "failed"
    warehouse.record_metric(context["run_id"], "dbt_build", started, status,
                            rows_in=summary["tests"], rows_out=summary["tests_pass"],
                            rows_rejected=summary["tests_fail"])
    log.info("dbt summary: %s", summary)
    if returncode != 0:
        raise RuntimeError(f"dbt build failed (exit code {returncode}): {summary}")
    return summary


default_args = {
    "owner": "mona",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="rees46_daily_pipeline",
    description="REES46 daily pipeline: raw -> silver -> warehouse (built up day by day)",
    start_date=datetime(2019, 10, 1),
    end_date=datetime(2019, 10, 31),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["rees46", "pipeline"],
) as dag:
    start = EmptyOperator(task_id="start")
    ingest_events = PythonOperator(task_id="ingest_events", python_callable=_ingest_events)
    ingest_fx = PythonOperator(task_id="ingest_fx", python_callable=_ingest_fx)
    raw_done = EmptyOperator(task_id="raw_done")
    raw_to_silver = BashOperator(
        task_id="raw_to_silver",
        bash_command=(
            "bash /opt/project/scripts/spark_submit.sh jobs/raw_to_silver.py "
            "--date {{ ds }} --run-id '{{ run_id }}'"
        ),
    )

    silver_to_warehouse = BashOperator(
        task_id="silver_to_warehouse",
        bash_command=(
            "bash /opt/project/scripts/spark_submit.sh jobs/silver_to_warehouse.py "
            "--date {{ ds }} --run-id '{{ run_id }}'"
        ),
    )
    # dbt build = seeds + models + tests in dependency order. A failing test
    # (severity error) fails this task, so bad data never reaches the dashboard silently.
    # One retry only: a failing data test is not fixed by waiting.
    dbt_build = PythonOperator(task_id="dbt_build", python_callable=_dbt_build, retries=1)

    start >> [ingest_events, ingest_fx] >> raw_done >> raw_to_silver >> silver_to_warehouse >> dbt_build
