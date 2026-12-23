"""One-time step: turn the big monthly REES46 file into a daily landing zone.

Reads data/source/<month file> (about 5 GB), keeps about 1/N of the users with
all their events (N = REES46_SAMPLE_MOD, default 4), and writes one gzip CSV
per day to data/landing/rees46_events/event_date=YYYY-MM-DD/.
The landing zone plays the role of the source system: the daily pipeline then
picks up one day's file at a time (incremental load).

Run from Airflow (DAG rees46_prepare_landing) or by hand:
  docker compose exec airflow-scheduler bash /opt/project/scripts/spark_submit.sh jobs/prepare_landing.py
"""
import argparse
import os
import time

from pyspark.sql import functions as F

from jobs.common.sampling import add_event_date, sample_users
from jobs.common.schemas import REES46_EVENTS_SCHEMA
from jobs.common.spark_utils import get_logger, get_spark, log_event

PROJECT = "file:///opt/project"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default=os.environ.get("REES46_SOURCE_FILE", "2019-Oct.csv"))
    parser.add_argument("--modulus", type=int, default=int(os.environ.get("REES46_SAMPLE_MOD", "4")))
    args = parser.parse_args()

    log = get_logger("prepare_landing")
    start = time.time()
    spark = get_spark("rees46_prepare_landing")

    src = f"{PROJECT}/data/source/{args.source}"
    out = f"{PROJECT}/data/landing/rees46_events"

    events = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(REES46_EVENTS_SCHEMA)
        .csv(src)
    )
    sample = add_event_date(sample_users(events, args.modulus))

    # One gzip file per day, columns exactly as in the source file
    (
        sample.repartition("event_date")
        .write.mode("overwrite")
        .partitionBy("event_date")
        .option("header", True)
        .option("compression", "gzip")
        .csv(out)
    )

    per_day = (
        spark.read.option("header", True).csv(out)
        .groupBy("event_date").count().orderBy("event_date").collect()
    )
    total = sum(r["count"] for r in per_day)
    for r in per_day:
        log_event(log, "landing day", stage="prepare_landing", event_date=r["event_date"], rows=r["count"])
    log_event(
        log, "landing ready", stage="prepare_landing", source=args.source, modulus=args.modulus,
        days=len(per_day), rows=total, duration_sec=round(time.time() - start, 1),
    )
    if total == 0:
        raise RuntimeError("Sample is empty: check the source file name and its header")
    spark.stop()


if __name__ == "__main__":
    main()
