"""Day 1 smoke test: Spark cluster -> HDFS -> SQL Server, end to end.

Run from Airflow (DAG platform_smoke_test) or by hand:
  docker compose exec airflow-scheduler bash /opt/project/scripts/spark_submit.sh jobs/smoke_test.py
"""
import time

from pyspark.sql import functions as F

from jobs.common.spark_utils import get_logger, get_spark, jdbc_options, log_event

HDFS_PATH = "hdfs://namenode:8020/data/rees46/tmp/smoke_test"


def main():
    log = get_logger("smoke_test")
    start = time.time()
    spark = get_spark("platform_smoke_test")

    df = spark.range(0, 100_000).withColumn("bucket", F.col("id") % 10)
    df.write.mode("overwrite").parquet(HDFS_PATH)
    rows_hdfs = spark.read.parquet(HDFS_PATH).count()
    log_event(log, "hdfs write/read ok", stage="smoke_hdfs", rows=rows_hdfs)

    summary = df.groupBy("bucket").count()
    summary.write.format("jdbc").options(**jdbc_options("staging.smoke_test")).mode("overwrite").save()
    rows_sql = spark.read.format("jdbc").options(**jdbc_options("staging.smoke_test")).load().count()
    log_event(log, "sql server write/read ok", stage="smoke_sqlserver", rows=rows_sql)

    assert rows_hdfs == 100_000, rows_hdfs
    assert rows_sql == 10, rows_sql
    log_event(log, "smoke test passed", stage="smoke", duration_sec=round(time.time() - start, 2))
    spark.stop()


if __name__ == "__main__":
    main()
