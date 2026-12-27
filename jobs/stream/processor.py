"""Spark Structured Streaming: Kafka topic rees46.events -> lake + SQL Server.

Every micro-batch (default every 10 seconds):
  1. parse the JSON messages and type them like the silver layer
  2. drop duplicate messages (same event_id) with a 2-minute watermark on the Kafka time
  3. apply the silver quality rules; broken events go to quarantine
  4. valid events  -> hdfs:///data/rees46/stream/events/batch_id=<n>/       (Parquet)
     broken events -> hdfs:///data/rees46/stream/quarantine/batch_id=<n>/   (Parquet)
                      and SQL Server quarantine.stream_events_rejected
  5. per minute and event type: events and revenue -> stream.event_metrics_minute
  6. one row per batch (rows, rejected, latency) -> ops.stream_batches

Exactly-once results: Spark's checkpoint remembers the Kafka offsets of every batch.
If a batch runs again after a crash, the Parquet folder of that batch is overwritten
and the SQL Server part is skipped, because its batch_id is already in ops.stream_batches
(written in the same transaction as the metrics).

Runs as the compose service stream-processor (profile "streaming"):
  docker compose --profile streaming up -d stream-processor
"""
import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from jobs.common.spark_utils import get_logger, get_spark, log_event
from jobs.silver import transformations as T

LAKE = "hdfs://namenode:8020/data/rees46"
QUERY_NAME = "rees46_stream"

MESSAGE_SCHEMA = StructType([StructField(c, StringType()) for c in [
    "event_id", "event_time", "original_event_time", "event_type", "product_id", "category_id",
    "category_code", "brand", "price", "user_id", "user_session",
]])

log = get_logger("stream_processor")


# ---------------------------------------------------------------- pure steps (unit-tested)
def parse_messages(kafka_df: DataFrame) -> DataFrame:
    """Kafka rows (value bytes, timestamp) -> one typed event per message.
    A message that is not JSON at all keeps a null event_time and is rejected later."""
    msg = F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA)
    parsed = kafka_df.select(msg.alias("m"), F.col("timestamp").alias("kafka_ts"),
                             F.col("value").cast("string").alias("raw_value"))
    flat = parsed.select("m.*", "kafka_ts", "raw_value")
    std = T.standardize(flat.withColumn("_extra", F.lit(None).cast("string")))
    return std.withColumn("event_id", F.coalesce("event_id", F.sha2("raw_value", 256)))


def split(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Same rules as the silver layer, without wrong_day (live events have no fixed day)."""
    return T.split_valid_rejected(df, None)


def minute_metrics(valid: DataFrame) -> DataFrame:
    """Events and revenue per minute and event type, for one micro-batch."""
    return (
        valid.groupBy(F.date_trunc("minute", "event_ts").alias("window_start"), "event_type")
        .agg(F.count("*").alias("events"),
             F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)).alias("revenue_usd"),
             F.max("kafka_ts").alias("last_kafka_ts"))
    )


def batch_stats(df: DataFrame) -> dict:
    row = df.agg(
        F.count("*").alias("rows_in"),
        F.min("kafka_ts").alias("min_kafka_ts"),
        F.max("kafka_ts").alias("max_kafka_ts"),
        F.avg(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("kafka_ts")).alias("avg_latency_sec"),
    ).first()
    return row.asDict()


# ---------------------------------------------------------------- side effects
def _save_to_warehouse(batch_id: int, stats: dict, metrics: list, rejected: list) -> bool:
    """One transaction: skip if this batch was saved before, else add the minute counts,
    the rejected rows and the batch row. Returns False when the batch was a replay."""
    import pyodbc

    from jobs.common import warehouse

    conn = pyodbc.connect(warehouse.connection_string(), timeout=15, autocommit=False)
    try:
        cur = conn.cursor()
        seen = cur.execute("SELECT 1 FROM ops.stream_batches WITH (UPDLOCK, HOLDLOCK) "
                           "WHERE query_name = ? AND batch_id = ?", QUERY_NAME, batch_id).fetchone()
        if seen:
            conn.rollback()
            return False
        cur.fast_executemany = True
        if metrics:
            cur.executemany("""
                MERGE stream.event_metrics_minute AS t
                USING (SELECT ? AS window_start, ? AS event_type, ? AS events, ? AS revenue_usd, ? AS last_kafka_ts) AS s
                   ON t.window_start = s.window_start AND t.event_type = s.event_type
                WHEN MATCHED THEN UPDATE SET events = t.events + s.events,
                     revenue_usd = t.revenue_usd + s.revenue_usd,
                     last_kafka_ts = CASE WHEN s.last_kafka_ts > t.last_kafka_ts THEN s.last_kafka_ts ELSE t.last_kafka_ts END,
                     updated_at = SYSUTCDATETIME()
                WHEN NOT MATCHED THEN INSERT (window_start, event_type, events, revenue_usd, last_kafka_ts)
                     VALUES (s.window_start, s.event_type, s.events, s.revenue_usd, s.last_kafka_ts);""",
                [(m["window_start"], m["event_type"], m["events"], round(m["revenue_usd"] or 0, 2),
                  m["last_kafka_ts"]) for m in metrics])
        if rejected:
            cur.executemany(
                "INSERT INTO quarantine.stream_events_rejected (batch_id, reject_reason, event_id, "
                "event_time, event_type, product_id, user_id, price, kafka_ts) VALUES (?,?,?,?,?,?,?,?,?)",
                [(batch_id, r["reject_reason"], r["event_id"], (r["event_time"] or "")[:100],
                  (r["event_type"] or "")[:100], r["product_id"], r["user_id"], r["price"], r["kafka_ts"])
                 for r in rejected])
        cur.execute(
            "INSERT INTO ops.stream_batches (query_name, batch_id, rows_in, rows_valid, rows_rejected, "
            "min_kafka_ts, max_kafka_ts, avg_latency_sec) VALUES (?,?,?,?,?,?,?,?)",
            QUERY_NAME, batch_id, stats["rows_in"], stats["rows_valid"], len(rejected),
            stats["min_kafka_ts"], stats["max_kafka_ts"],
            None if stats["avg_latency_sec"] is None else round(stats["avg_latency_sec"], 2))
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def process_batch(df: DataFrame, batch_id: int) -> None:
    df = df.persist()
    try:
        stats = batch_stats(df)
        if not stats["rows_in"]:
            return
        valid, rejected = split(df)
        valid = valid.persist()
        stats["rows_valid"] = valid.count()
        (valid.select("event_id", *T.silver_columns(valid).columns, "original_event_time", "kafka_ts")
         .write.mode("overwrite").parquet(f"{LAKE}/stream/events/batch_id={batch_id}"))
        rejected_rows = rejected.select("reject_reason", "event_id", "event_time", "event_type",
                                        F.col("product_id").cast("bigint"), F.col("user_id").cast("bigint"),
                                        F.col("price").cast("decimal(12,2)"), "kafka_ts", "raw_value")
        if rejected_rows.limit(1).count():
            rejected_rows.write.mode("overwrite").parquet(f"{LAKE}/stream/quarantine/batch_id={batch_id}")
        metrics = [r.asDict() for r in minute_metrics(valid).collect()]
        rejected_list = [r.asDict() for r in rejected_rows.drop("raw_value").collect()]
        saved = _save_to_warehouse(batch_id, stats, metrics, rejected_list)
        log_event(log, "batch done" if saved else "batch replay skipped", batch_id=batch_id,
                  rows_in=stats["rows_in"], rows_valid=stats["rows_valid"], rows_rejected=len(rejected_list),
                  metric_rows=len(metrics), avg_latency_sec=stats["avg_latency_sec"])
        valid.unpersist()
    finally:
        df.unpersist()


def build_query(spark: SparkSession, trigger_seconds: int, max_offsets: int, available_now: bool):
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.environ.get("KAFKA_TOPIC", "rees46.events"))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    events = (
        parse_messages(kafka)
        # The producer may send a message twice. Same event_id within 2 minutes = one event.
        .withWatermark("kafka_ts", "2 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    writer = (events.writeStream.queryName(QUERY_NAME).foreachBatch(process_batch)
              .option("checkpointLocation", f"{LAKE}/checkpoints/{QUERY_NAME}"))
    writer = writer.trigger(availableNow=True) if available_now else writer.trigger(
        processingTime=f"{trigger_seconds} seconds")
    return writer.start()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--trigger-seconds", type=int, default=int(os.environ.get("STREAM_TRIGGER_SECONDS", 10)))
    p.add_argument("--max-offsets", type=int, default=20000, help="most messages per micro-batch")
    p.add_argument("--available-now", action="store_true", help="process what is in Kafka, then stop")
    a = p.parse_args()
    spark = get_spark("rees46_stream_processor")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    query = build_query(spark, a.trigger_seconds, a.max_offsets, a.available_now)
    log_event(log, "stream started", query=QUERY_NAME, trigger_seconds=a.trigger_seconds)
    query.awaitTermination()


if __name__ == "__main__":
    main()
