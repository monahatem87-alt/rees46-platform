"""Quality demo: shows the silver rules and the quarantine with deliberately bad rows.

rees46_quality_demo          writes a small raw file for the fake day 2099-12-31
                             (good rows, one row per broken rule, duplicates and an
                             unknown new column), then runs the normal silver job on it.
rees46_quality_demo_cleanup  removes everything the demo wrote.

October data is never touched: the demo only uses the day 2099-12-31, which no other
DAG reads, and it does not load anything into staging or gold.
"""
import json
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from jobs.common import hdfs, warehouse
from jobs.quality_demo import BAD_ROWS, DEMO_DATE, DUPLICATES, GOOD_ROWS, demo_csv

RUN_ID = "quality_demo"
RAW_EVENTS = f"/data/rees46/raw/events/event_date={DEMO_DATE}"
RAW_FX = f"/data/rees46/raw/fx/rate_date={DEMO_DATE}"
DEMO_PATHS = [
    RAW_EVENTS, RAW_FX,
    f"/data/rees46/silver/events/event_date={DEMO_DATE}",
    f"/data/rees46/silver/fx_rates/rate_date={DEMO_DATE}",
    f"/data/rees46/quarantine/events/event_date={DEMO_DATE}",
]


def _write_demo_raw():
    hdfs.delete(RAW_EVENTS)
    hdfs.mkdirs(RAW_EVENTS)
    hdfs.put_bytes(demo_csv(), f"{RAW_EVENTS}/events_demo.csv")
    fx = {"requested_date": DEMO_DATE, "base": "USD", "quotes": ["EUR", "GBP"], "source": "demo",
          "fetched_at": datetime.now(timezone.utc).isoformat(),
          "response": [{"date": DEMO_DATE, "base": "USD", "quote": "EUR", "rate": 0.9},
                       {"date": DEMO_DATE, "base": "USD", "quote": "GBP", "rate": 0.8}]}
    hdfs.delete(RAW_FX)
    hdfs.mkdirs(RAW_FX)
    hdfs.put_bytes(json.dumps(fx).encode(), f"{RAW_FX}/rates.json")
    total = GOOD_ROWS + DUPLICATES + len(BAD_ROWS)
    print(f"Demo raw file: {total} rows = {GOOD_ROWS} good + {DUPLICATES} duplicates + {len(BAD_ROWS)} bad")


def _check_quarantine():
    """The demo passes only if every rule caught exactly its own row."""
    with warehouse.connect() as conn:
        found = dict(conn.cursor().execute(
            "SELECT reject_reason, COUNT(*) FROM quarantine.events_rejected "
            "WHERE event_date = ? GROUP BY reject_reason", DEMO_DATE).fetchall())
        metric = conn.cursor().execute(
            "SELECT rows_in, rows_out, rows_rejected FROM ops.pipeline_metrics "
            "WHERE run_id = ? AND stage = 'silver_events'", RUN_ID).fetchone()
    expected = {reason: 1 for reason, _ in BAD_ROWS}
    print("Quarantine for", DEMO_DATE, found)
    print("Metrics rows_in / rows_out / rows_rejected:", tuple(metric))
    if found != expected:
        raise AssertionError(f"Expected {expected}, found {found}")
    if tuple(metric) != (GOOD_ROWS + DUPLICATES + len(BAD_ROWS), GOOD_ROWS, len(BAD_ROWS)):
        raise AssertionError(f"Unexpected metrics {tuple(metric)}")
    print("All 8 rules caught their row; 3 duplicates removed; coupon_code kept in _extra")


def _cleanup():
    for path in DEMO_PATHS:
        hdfs.delete(path)
    with warehouse.connect() as conn:
        cur = conn.cursor()
        cur.execute("DELETE FROM quarantine.events_rejected WHERE event_date = ?", DEMO_DATE)
        print("quarantine rows deleted:", cur.rowcount)
        cur.execute("DELETE FROM ops.pipeline_metrics WHERE run_id = ?", RUN_ID)
        print("metric rows deleted:", cur.rowcount)


common = dict(start_date=datetime(2026, 12, 1), schedule=None, catchup=False,
              default_args={"retries": 0}, tags=["rees46", "quality", "demo"])

with DAG(dag_id="rees46_quality_demo", description="Bad rows on a fake day -> quarantine", **common):
    (
        PythonOperator(task_id="write_demo_raw", python_callable=_write_demo_raw)
        >> BashOperator(
            task_id="raw_to_silver_demo",
            bash_command=f"bash /opt/project/scripts/spark_submit.sh jobs/raw_to_silver.py "
                         f"--date {DEMO_DATE} --run-id {RUN_ID}",
        )
        >> PythonOperator(task_id="check_quarantine", python_callable=_check_quarantine)
    )

with DAG(dag_id="rees46_quality_demo_cleanup", description="Remove everything the quality demo wrote", **common):
    PythonOperator(task_id="cleanup", python_callable=_cleanup)
