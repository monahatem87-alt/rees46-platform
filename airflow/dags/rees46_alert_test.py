"""Fails on purpose, to show the failure alert (Telegram, or a warning in the log
when Telegram is not configured). Trigger it by hand; it never runs on a schedule."""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from common.alerts import notify_failure


def _fail():
    raise RuntimeError("Planned failure: testing the alert")


with DAG(
    dag_id="rees46_alert_test",
    description="Fails on purpose to test the failure alert",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0, "on_failure_callback": notify_failure},
    tags=["rees46", "monitoring"],
) as dag:
    PythonOperator(task_id="fail_on_purpose", python_callable=_fail)
