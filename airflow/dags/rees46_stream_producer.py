"""Sends one October day to Kafka as a live stream (jobs/stream/producer.py).

Trigger by hand with config, for example
  {"day": "2019-10-31", "events_per_sec": 200, "max_events": 60000}
The consumer is the stream-processor service (profile "streaming").
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from common.alerts import notify_failure
from jobs.stream import producer


def _produce(params, **_):
    return producer.run(params["day"], params["events_per_sec"], params["max_events"],
                        params["bad_rate"], params["dup_rate"])


with DAG(
    dag_id="rees46_stream_producer",
    description="Replay one October day into Kafka as live events",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    params={
        "day": Param("2019-10-31", type="string", description="landing day to replay"),
        "events_per_sec": Param(200, type="integer", minimum=1, maximum=5000),
        "max_events": Param(60000, type="integer", minimum=1, maximum=400000),
        "bad_rate": Param(0.002, type="number", minimum=0, maximum=0.5,
                          description="share of messages broken on purpose"),
        "dup_rate": Param(0.002, type="number", minimum=0, maximum=0.5,
                          description="share of messages sent twice"),
    },
    default_args={"retries": 0, "on_failure_callback": notify_failure,
                  "execution_timeout": timedelta(minutes=60)},
    tags=["rees46", "streaming"],
) as dag:
    PythonOperator(task_id="produce_events", python_callable=_produce)
