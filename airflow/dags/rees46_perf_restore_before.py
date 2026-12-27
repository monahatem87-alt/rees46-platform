"""Restores the "before" run times in ops.task_durations from Airflow's own history.

Why: rees46_perf_snapshot with label "before", triggered after the October rerun,
replaced the day 4 timings with the new ones. Airflow keeps every cleared attempt
in task_instance_history, so the original attempts are still there.

What it does (one click, nothing is written unless the numbers match):
  1. takes the successful attempts of rees46_daily_pipeline's scheduled runs that
     STARTED on `history_date` (the day the day 4 version ran October) from
     task_instance_history; per run and task, the last such attempt
  2. computes runs / avg / min / max per task, the same way ops.v_perf_by_task does
  3. compares them with the values seen before the mistake (`expected`, from the
     SSMS screenshot); every task must have 31 runs and match within 0.01 s
  4. only then replaces the rows with label "before" (the "after" rows are not touched)

__whole_run__ cannot be copied exactly (the clear overwrote the run's start and end),
so it is rebuilt as first task start -> last task end of each run, and stored with
state = 'reconstructed'. Its difference to the original is printed in the log.
"""
from collections import defaultdict
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal

from airflow import DAG
from airflow.models.param import Param
from airflow.models.taskinstancehistory import TaskInstanceHistory
from airflow.operators.python import PythonOperator
from airflow.utils.session import create_session
from sqlalchemy import func

from jobs.common import warehouse

PIPELINE = "rees46_daily_pipeline"
TOLERANCE = Decimal("0.011")

# runs, avg, min, max seconds of the original "before" snapshot (SSMS screenshot, 2026-12-27)
EXPECTED = {
    "dbt_build": [31, 36.34, 12.41, 64.87],
    "raw_to_silver": [31, 23.87, 21.79, 27.50],
    "silver_to_warehouse": [31, 19.27, 17.06, 22.74],
    "ingest_events": [31, 1.85, 0.88, 3.54],
    "ingest_fx": [31, 1.47, 0.63, 20.48],
}
EXPECTED_WHOLE_RUN = [31, 88.63, 61.38, 136.24]


def two(x) -> Decimal:
    return Decimal(str(x)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def stats(values: list[Decimal]) -> list:
    return [len(values), two(sum(values) / len(values)), min(values), max(values)]


def _restore(params, **_):
    day = date.fromisoformat(params["history_date"])
    expected = params["expected"]
    picked = {}
    with create_session() as session:
        rows = (session.query(TaskInstanceHistory)
                .filter(TaskInstanceHistory.dag_id == PIPELINE,
                        TaskInstanceHistory.run_id.like("scheduled__%"),
                        TaskInstanceHistory.state == "success",
                        func.date(TaskInstanceHistory.start_date) == day)
                .all())
        for h in rows:
            key = (h.run_id, h.task_id)
            if key not in picked or h.end_date > picked[key]["end"]:
                picked[key] = {"start": h.start_date, "end": h.end_date, "duration": h.duration}
    print(f"Attempts found in task_instance_history that started on {day}: {len(rows)} "
          f"({len(picked)} run/task pairs)")
    if not picked:
        raise RuntimeError(f"No history for {day}: nothing restored. The averages from the screenshot still stand.")

    by_task = defaultdict(list)
    for (run_id, task_id), a in picked.items():
        by_task[task_id].append((run_id, a))

    ok = True
    print(f"{'task':22} {'found (runs/avg/min/max)':34} expected")
    for task_id, exp in expected.items():
        got = stats([two(a["duration"]) for _, a in by_task.get(task_id, [])]) if task_id in by_task else [0]
        match = (len(got) == 4 and got[0] == exp[0]
                 and all(abs(g - Decimal(str(e))) <= TOLERANCE for g, e in zip(got[1:], exp[1:])))
        ok &= match
        print(f"{task_id:22} {str([str(g) for g in got]):34} {exp}  {'OK' if match else 'DIFFERENT'}")

    runs = defaultdict(list)
    for (run_id, _), a in picked.items():
        runs[run_id].append(a)
    whole = {run_id: two((max(a["end"] for a in atts) - min(a["start"] for a in atts)).total_seconds())
             for run_id, atts in runs.items()}
    w = stats(list(whole.values()))
    print(f"{'__whole_run__':22} {str([str(g) for g in w]):34} {EXPECTED_WHOLE_RUN}  "
          f"(reconstructed: first task start -> last task end)")

    if not ok:
        raise RuntimeError("The history does not match the original 'before' numbers: nothing was written.")

    out = []
    for task_id, items in by_task.items():
        for run_id, a in items:
            out.append(("before", run_id, _logical_date(run_id), task_id, "success", float(two(a["duration"]))))
    for run_id, secs in whole.items():
        out.append(("before", run_id, _logical_date(run_id), "__whole_run__", "reconstructed", float(secs)))

    with warehouse.connect() as conn:
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute("DELETE FROM ops.task_durations WHERE label = 'before'")
        cur.fast_executemany = True
        cur.executemany("INSERT INTO ops.task_durations (label, run_id, logical_date, task_id, state, duration_sec) "
                        "VALUES (?, ?, ?, ?, ?, ?)", out)
        conn.commit()
    print(f"Restored {len(out)} rows with label 'before'. Rows with label 'after' were not touched.")
    return len(out)


def _logical_date(run_id: str) -> date:
    # scheduled__2019-10-05T00:00:00+00:00 -> 2019-10-05
    return datetime.fromisoformat(run_id.split("__", 1)[1]).date()


with DAG(
    dag_id="rees46_perf_restore_before",
    description="Restore the 'before' run times from Airflow history (checks them first)",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    params={
        "history_date": Param("2026-12-24", type="string",
                              description="UTC date on which the day 4 version ran October"),
        "expected": Param(EXPECTED, type="object",
                          description="task -> [runs, avg, min, max] seen before the mistake"),
    },
    default_args={"retries": 0},
    tags=["rees46", "performance"],
) as dag:
    PythonOperator(task_id="restore_before_from_history", python_callable=_restore)
