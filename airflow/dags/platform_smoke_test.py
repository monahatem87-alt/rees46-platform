"""Day 1: checks that every service in the stack works, in one click.

Trigger it once after `docker compose up`. All tasks green = environment ready.
"""
import os
from datetime import datetime, timedelta

import pyodbc
import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from confluent_kafka.admin import AdminClient

from common.alerts import notify_failure


def check_hdfs():
    resp = requests.get(f"{os.environ['WEBHDFS_URL']}/data/rees46?op=LISTSTATUS", timeout=10)
    resp.raise_for_status()
    folders = sorted(f["pathSuffix"] for f in resp.json()["FileStatuses"]["FileStatus"])
    print("HDFS folders:", folders)
    missing = {"raw", "silver", "quarantine", "stream", "checkpoints"} - set(folders)
    if missing:
        raise RuntimeError(f"Missing HDFS folders: {missing}")


def check_kafka():
    topics = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]}).list_topics(timeout=10).topics
    print("Kafka topics:", list(topics))
    if "rees46.events" not in topics:
        raise RuntimeError("Topic rees46.events not found")


def check_sqlserver():
    conn = pyodbc.connect(
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.environ['DW_HOST']},{os.environ['DW_PORT']};DATABASE={os.environ['DW_DATABASE']};"
        f"UID={os.environ['DW_USER']};PWD={os.environ['DW_PASSWORD']};TrustServerCertificate=yes",
        timeout=10,
    )
    rows = conn.cursor().execute("SELECT name FROM sys.schemas WHERE name IN ('staging','gold','quarantine','ops')").fetchall()
    schemas = sorted(r[0] for r in rows)
    print("Warehouse schemas:", schemas)
    if len(schemas) != 4:
        raise RuntimeError(f"Expected 4 schemas, found {schemas}")


default_args = {
    "owner": "mona",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="platform_smoke_test",
    description="Checks HDFS, Kafka, SQL Server, Spark and dbt are all reachable",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["day1", "infra"],
) as dag:
    hdfs = PythonOperator(task_id="check_hdfs", python_callable=check_hdfs)
    kafka = PythonOperator(task_id="check_kafka", python_callable=check_kafka)
    sqlserver = PythonOperator(task_id="check_sqlserver", python_callable=check_sqlserver)
    spark = BashOperator(
        task_id="spark_hdfs_to_sqlserver",
        bash_command="bash /opt/project/scripts/spark_submit.sh jobs/smoke_test.py",
    )
    dbt = BashOperator(
        task_id="dbt_debug",
        bash_command="cd $DBT_PROJECT_DIR && $DBT_BIN debug --connection",
    )

    [hdfs, kafka, sqlserver] >> spark >> dbt
