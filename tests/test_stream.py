"""Unit tests for the streaming producer and processor (no Kafka needed)."""
import json
import random
from datetime import datetime, timezone

from pyspark.sql import functions as F

from jobs.stream import processor, producer

ROW = {
    "event_time": "2019-10-31 10:00:00 UTC", "event_type": "purchase", "product_id": "100",
    "category_id": "1", "category_code": "electronics.audio", "brand": "", "price": "20.50",
    "user_id": "5", "user_session": "s1",
}
NOW = datetime(2026, 12, 27, 12, 0, 30, tzinfo=timezone.utc)


def test_to_message_is_live_and_keeps_original_time():
    msg = producer.to_message(ROW, NOW)
    assert msg["event_time"] == "2026-12-27 12:00:30 UTC"
    assert msg["original_event_time"] == "2019-10-31 10:00:00 UTC"
    assert msg["brand"] is None and msg["price"] == "20.50"


def test_plan_messages_injects_bad_and_duplicates():
    rows = [dict(ROW, user_id=str(i)) for i in range(2000)]
    planned = list(producer.plan_messages(rows, lambda: NOW, random.Random(1), 0.05, 0.05))
    kinds = [k for _, k in planned]
    assert kinds.count("duplicate") > 0
    assert sum(k in producer.BREAKERS for k in kinds) > 0
    # a duplicate is an exact copy of the message right before it
    for i, (msg, kind) in enumerate(planned):
        if kind == "duplicate":
            assert msg == planned[i - 1][0]
    assert len(planned) == 2000 + kinds.count("duplicate")


def kafka_frame(spark, messages):
    rows = [(m if isinstance(m, str) else json.dumps(m), datetime(2026, 12, 27, 12, 0, 40)) for m in messages]
    return spark.createDataFrame(rows, "value string, timestamp timestamp")


def test_parse_split_and_minute_metrics(spark):
    good = producer.to_message(ROW, NOW)
    view = producer.to_message(dict(ROW, event_type="view"), NOW)
    bad = producer.to_message(ROW, NOW)
    producer.BREAKERS["negative_price"](bad)
    events = processor.parse_messages(kafka_frame(spark, [good, view, bad, "not json"]))
    valid, rejected = processor.split(events)
    assert valid.count() == 2
    reasons = sorted(r["reject_reason"] for r in rejected.collect())
    assert reasons == ["bad_event_time", "negative_price"]
    metrics = {r["event_type"]: r for r in processor.minute_metrics(valid).collect()}
    assert str(metrics["purchase"]["window_start"]) == "2026-12-27 12:00:00"
    assert metrics["purchase"]["revenue_usd"] == 20.5 and metrics["view"]["revenue_usd"] == 0.0


def test_not_json_gets_an_id(spark):
    events = processor.parse_messages(kafka_frame(spark, ["not json"]))
    assert events.where(F.col("event_id").isNotNull()).count() == 1
