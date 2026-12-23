"""Warehouse load for one business day: silver Parquet -> SQL Server staging.

  hdfs:///data/rees46/silver/events/event_date=<day>/   -> staging.events
  hdfs:///data/rees46/silver/fx_rates/rate_date=<day>/  -> staging.fx_rates

Incremental and idempotent: only the run's day is read, and that day is
deleted from staging before it is appended, so a rerun never duplicates.
dbt then builds the gold star schema from these tables.

Usage: spark_submit.sh jobs/silver_to_warehouse.py --date 2019-10-01 --run-id <airflow run_id>
"""
import argparse
import time

from pyspark.sql import functions as F

from jobs.common import warehouse
from jobs.common.spark_utils import get_logger, get_spark, jdbc_options, log_event
from jobs.silver.transformations import add_event_id

LAKE = "hdfs://namenode:8020/data/rees46"

log = get_logger("silver_to_warehouse")


def delete_day(table: str, column: str, day: str) -> int:
    with warehouse.connect() as conn:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {table} WHERE {column} = ?", day)
        return cur.rowcount


def write(df, table: str) -> None:
    (df.write.format("jdbc").options(**jdbc_options(table))
     .option("batchsize", 20000)
     .option("useBulkCopyForBatchInsert", "true")   # mssql-jdbc bulk copy: much faster inserts
     .mode("append").save())


def load_events(spark, day: str) -> dict:
    silver = spark.read.parquet(f"{LAKE}/silver/events/event_date={day}")
    staged = (
        add_event_id(silver)
        .withColumn("event_date", F.lit(day).cast("date"))
        .withColumn("price", F.col("price").cast("decimal(12,2)"))
        .withColumn("loaded_at", F.current_timestamp())
        .select("event_id", "event_date", "event_ts", "event_type", "product_id", "category_id",
                "category_code", "category_l1", "category_l2", "category_l3", "brand", "price",
                "user_id", "user_session", "_extra", "loaded_at")
        .cache()
    )
    rows_in = staged.count()
    deleted = delete_day("staging.events", "event_date", day)
    write(staged.coalesce(2), "staging.events")
    staged.unpersist()
    with warehouse.connect() as conn:
        rows_out = conn.cursor().execute(
            "SELECT COUNT_BIG(*) FROM staging.events WHERE event_date = ?", day).fetchone()[0]
    if rows_out != rows_in:
        raise RuntimeError(f"staging.events has {rows_out} rows for {day}, expected {rows_in}")
    return {"rows_in": rows_in, "rows_out": rows_out, "replaced_rows": deleted}


def load_fx(spark, day: str) -> dict:
    fx = (spark.read.parquet(f"{LAKE}/silver/fx_rates/rate_date={day}")
          .withColumn("rate_date", F.lit(day).cast("date"))
          .withColumn("effective_date", F.col("effective_date").cast("date"))
          .withColumn("rate", F.col("rate").cast("decimal(18,8)"))
          .withColumn("loaded_at", F.current_timestamp())
          .select("rate_date", "effective_date", "base", "quote", "rate", "loaded_at"))
    rows = fx.count()
    delete_day("staging.fx_rates", "rate_date", day)
    write(fx, "staging.fx_rates")
    return {"rows_in": rows, "rows_out": rows}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--run-id", default=f"manual__{time.strftime('%Y%m%dT%H%M%S')}")
    args = parser.parse_args()

    spark = get_spark(f"silver_to_warehouse_{args.date}")
    for stage, func in (("warehouse_events", load_events), ("warehouse_fx", load_fx)):
        started = warehouse.utcnow()
        try:
            result = func(spark, args.date)
        except Exception:
            warehouse.record_metric(args.run_id, stage, started, "failed")
            raise
        warehouse.record_metric(args.run_id, stage, started, "success",
                                rows_in=result["rows_in"], rows_out=result["rows_out"])
        log_event(log, "staging load done", stage=stage, event_date=args.date, **result)
    warehouse.set_watermark("warehouse_events", args.date)
    spark.stop()


if __name__ == "__main__":
    main()
