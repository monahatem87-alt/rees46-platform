"""Silver layer for one business day: raw HDFS files -> clean Parquet.

  events: align schema -> standardize -> quarantine bad rows -> drop duplicates
  fx:     raw JSON -> one row per (date, currency)

Outputs (each day is overwritten on rerun, so reruns never duplicate):
  hdfs:///data/rees46/silver/events/event_date=<day>/      Parquet
  hdfs:///data/rees46/silver/fx_rates/rate_date=<day>/     Parquet
  hdfs:///data/rees46/quarantine/events/event_date=<day>/  Parquet, with reject_reason
  SQL Server quarantine.events_rejected                    same rows, for SSMS / Power BI
  SQL Server ops.pipeline_metrics                          rows in / out / rejected / duplicates

Usage: spark_submit.sh jobs/raw_to_silver.py --date 2019-10-01 --run-id <airflow run_id>
"""
import argparse
import json
import time

from pyspark.sql import functions as F

from jobs.common import warehouse
from jobs.common.spark_utils import get_logger, get_spark, jdbc_options, log_event
from jobs.silver import transformations as T

LAKE = "hdfs://namenode:8020/data/rees46"

log = get_logger("raw_to_silver")


def process_events(spark, day: str) -> dict:
    raw = spark.read.option("header", True).csv(f"{LAKE}/raw/events/event_date={day}")
    rows_in = raw.count()

    aligned, schema_report = T.align_schema(raw)
    if schema_report["missing_columns"] or schema_report["new_columns"]:
        log_event(log, "schema change detected", stage="silver_events", event_date=day, **schema_report)

    std = T.standardize(aligned)
    valid, rejected = T.split_valid_rejected(std, day)
    valid = valid.cache()
    rows_valid = valid.count()
    deduped = T.drop_duplicates(valid)
    silver = T.silver_columns(deduped).withColumn("event_date", F.lit(day))

    (silver.repartition(1).write.mode("overwrite").partitionBy("event_date")
     .parquet(f"{LAKE}/silver/events"))
    rows_out = spark.read.parquet(f"{LAKE}/silver/events/event_date={day}").count()
    valid.unpersist()

    quarantine = (
        rejected.select(
            F.lit(day).alias("event_date"), "reject_reason", "event_time", "event_type",
            F.col("product_id").cast("string").alias("product_id"),
            F.col("user_id").cast("string").alias("user_id"),
            F.col("price").cast("string").alias("price"), "user_session", "_extra",
            F.current_timestamp().alias("quarantined_at"),
        ).cache()
    )
    rows_rejected = quarantine.count()
    (quarantine.repartition(1).write.mode("overwrite").partitionBy("event_date")
     .parquet(f"{LAKE}/quarantine/events"))

    # Same rows in SQL Server: delete the day first, so a rerun does not duplicate
    with warehouse.connect() as conn:
        conn.cursor().execute(
            "IF OBJECT_ID('quarantine.events_rejected') IS NOT NULL "
            "DELETE FROM quarantine.events_rejected WHERE event_date = ?", day)
    if rows_rejected:
        (quarantine.write.format("jdbc").options(**jdbc_options("quarantine.events_rejected"))
         .mode("append").save())
    quarantine.unpersist()

    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    return {
        "rows_in": rows_in, "rows_out": rows_out, "rows_rejected": rows_rejected,
        "duplicates": rows_valid - rows_out, "reject_reasons": reasons, **schema_report,
    }


def process_fx(spark, day: str) -> int:
    lines = spark.sparkContext.textFile(f"{LAKE}/raw/fx/rate_date={day}/rates.json").collect()
    rows = [r for line in lines if line.strip() for r in T.parse_fx_record(json.loads(line))]
    df = spark.createDataFrame(rows, "rate_date string, effective_date string, base string, quote string, rate double")
    df.repartition(1).write.mode("overwrite").partitionBy("rate_date").parquet(f"{LAKE}/silver/fx_rates")
    return len(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--run-id", default=f"manual__{time.strftime('%Y%m%dT%H%M%S')}")
    args = parser.parse_args()

    spark = get_spark(f"raw_to_silver_{args.date}")

    for stage, func in (("silver_events", process_events), ("silver_fx", process_fx)):
        started = warehouse.utcnow()
        try:
            result = func(spark, args.date)
        except Exception:
            warehouse.record_metric(args.run_id, stage, started, "failed")
            raise
        if stage == "silver_events":
            warehouse.record_metric(args.run_id, stage, started, "success", rows_in=result["rows_in"],
                                    rows_out=result["rows_out"], rows_rejected=result["rows_rejected"])
            log_event(log, "silver events done", stage=stage, event_date=args.date, **result)
            if result["rows_out"] == 0:
                raise RuntimeError(f"Silver events for {args.date} are empty")
        else:
            warehouse.record_metric(args.run_id, stage, started, "success", rows_in=result, rows_out=result)
            log_event(log, "silver fx done", stage=stage, rate_date=args.date, rows=result)

    spark.stop()


if __name__ == "__main__":
    main()
