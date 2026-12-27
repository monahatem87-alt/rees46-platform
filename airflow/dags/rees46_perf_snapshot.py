"""Copies the run times of rees46_daily_pipeline from Airflow into ops.task_durations,
under a label ("before" or "after" a change), for the performance comparison.

Trigger with config {"label": "before"} (or "after"). A label that is already saved
is NOT replaced (the task fails and says so), unless you also set "replace": true.
Compare in SQL Server with ops.v_perf_by_task and ops.v_perf_by_day.
"""
from datetime import datetime

from airflow import DAG
from airflow.models import DagRun, TaskInstance
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.session import create_session

from jobs.common import warehouse

PIPELINE = "rees46_daily_pipeline"


def _snapshot(params, **_):
    label = params["label"]
    with warehouse.connect() as conn:
        existing = conn.cursor().execute(
            "SELECT COUNT(*) FROM ops.task_durations WHERE label = ?", label).fetchone()[0]
    if existing and not params.get("replace"):
        raise RuntimeError(
            f"Label '{label}' is already saved ({existing} rows), nothing was changed. "
            f"Pick the other label, or trigger again with replace = true to overwrite it on purpose.")
    rows = []
    with create_session() as session:
        runs = (session.query(DagRun)
                .filter(DagRun.dag_id == PIPELINE, DagRun.run_type == "scheduled").all())
        for run in runs:
            day = run.logical_date.date()
            if run.state == "success" and run.start_date and run.end_date:
                rows.append((label, run.run_id, day, "__whole_run__", run.state,
                             round((run.end_date - run.start_date).total_seconds(), 2)))
            tis = (session.query(TaskInstance)
                   .filter(TaskInstance.dag_id == PIPELINE, TaskInstance.run_id == run.run_id).all())
            for ti in tis:
                if ti.duration is not None:
                    rows.append((label, run.run_id, day, ti.task_id, ti.state, round(ti.duration, 2)))
    with warehouse.connect() as conn:
        cur = conn.cursor()
        cur.execute("DELETE FROM ops.task_durations WHERE label = ?", label)
        if rows:
            cur.fast_executemany = True
            cur.executemany(
                "INSERT INTO ops.task_durations (label, run_id, logical_date, task_id, state, duration_sec) "
                "VALUES (?, ?, ?, ?, ?, ?)", rows)
    print(f"Saved {len(rows)} durations under label '{label}'")
    return len(rows)


with DAG(
    dag_id="rees46_perf_snapshot",
    description="Save the daily pipeline's run times under a label (before / after)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    params={
        "label": Param("after", type="string", enum=["before", "after"]),
        "replace": Param(False, type="boolean", description="overwrite a label that is already saved"),
    },
    tags=["rees46", "performance"],
) as dag:
    PythonOperator(task_id="snapshot_durations", python_callable=_snapshot)
