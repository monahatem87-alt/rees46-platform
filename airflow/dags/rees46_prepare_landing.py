"""One-time: sample the monthly REES46 file into a daily landing zone.

Before triggering: put the file from Kaggle in data/source/ (see README).
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from common.alerts import notify_failure


def check_source_file():
    path = f"/opt/project/data/source/{os.environ.get('REES46_SOURCE_FILE', '2019-Oct.csv')}"
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} not found. Download it from Kaggle and unzip it into data/source/.")
    print(f"Source file {path}: {os.path.getsize(path) / 1e9:.2f} GB")


with DAG(
    dag_id="rees46_prepare_landing",
    description="Sample the monthly REES46 file by user into one landing file per day",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "mona",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_failure,
    },
    tags=["day2", "ingestion"],
) as dag:
    check = PythonOperator(task_id="check_source_file", python_callable=check_source_file)
    prepare = BashOperator(
        task_id="sample_to_landing",
        bash_command="bash /opt/project/scripts/spark_submit.sh jobs/prepare_landing.py",
        execution_timeout=timedelta(minutes=60),
    )
    check >> prepare
