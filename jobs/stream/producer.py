"""Kafka producer: replays one day of REES46 events as a live stream.

Each landing row becomes one JSON message on topic rees46.events, sent at a fixed
rate. event_time is set to the moment of sending (the stream is "live"); the
original 2019 time is kept in original_event_time. The message key is the
user_id, so all events of a user go to the same partition, in order.

To show the streaming quality rules, a small share of messages can be sent
broken (bad_rate) or twice (dup_rate). Run it from Airflow (rees46_stream_producer)
or by hand:
  python -m jobs.stream.producer --day 2019-10-31 --events-per-sec 200 --max-events 60000
"""
import argparse
import csv
import glob
import gzip
import heapq
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/project/data/landing/rees46_events")
TOPIC = os.environ.get("KAFKA_TOPIC", "rees46.events")

# How a message can be broken on purpose, and the rule that must catch it
BREAKERS = {
    "bad_event_time": lambda m: m.update(event_time="not-a-time"),
    "bad_event_type": lambda m: m.update(event_type="click"),
    "missing_product_id": lambda m: m.update(product_id=None),
    "negative_price": lambda m: m.update(price="-1.00"),
}


def landing_rows(day: str, max_events: int) -> list[dict]:
    """The first max_events rows of one landing day, in event time order.
    heapq keeps only max_events rows in memory, not the whole day (~340,000 rows)."""
    files = sorted(glob.glob(f"{LANDING_DIR}/event_date={day}/*.csv.gz"))
    if not files:
        raise FileNotFoundError(f"No landing file for {day} in {LANDING_DIR}. Run rees46_prepare_landing first.")

    def read():
        for path in files:
            with gzip.open(path, "rt", newline="") as fh:
                reader = csv.reader(fh)
                header = next(reader)
                for values in reader:
                    yield tuple(values), header

    first = heapq.nsmallest(max_events, read(), key=lambda item: item[0][item[1].index("event_time")])
    return [dict(zip(header, values)) for values, header in first]


def to_message(row: dict, sent_at: datetime) -> dict:
    """One landing row -> one live message."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_time": sent_at.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "original_event_time": row["event_time"],
        "event_type": row["event_type"],
        "product_id": row["product_id"] or None,
        "category_id": row["category_id"] or None,
        "category_code": row["category_code"] or None,
        "brand": row["brand"] or None,
        "price": row["price"] or None,
        "user_id": row["user_id"] or None,
        "user_session": row["user_session"] or None,
    }


def plan_messages(rows, now_fn, rng: random.Random, bad_rate: float, dup_rate: float):
    """Yield (message, kind) in send order. kind is 'ok', 'duplicate' or a BREAKERS key."""
    for row in rows:
        msg = to_message(row, now_fn())
        roll = rng.random()
        if roll < bad_rate:
            kind = rng.choice(sorted(BREAKERS))
            BREAKERS[kind](msg)
            yield msg, kind
        else:
            yield msg, "ok"
            if roll < bad_rate + dup_rate:
                yield dict(msg), "duplicate"   # same event_id: the processor must drop it


def run(day: str, events_per_sec: int, max_events: int, bad_rate: float, dup_rate: float,
        seed: int = 46) -> dict:
    from confluent_kafka import Producer  # only needed when really sending

    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "linger.ms": 50,
                         "acks": "all", "enable.idempotence": True})
    rows = landing_rows(day, max_events)
    counts = {"ok": 0, "duplicate": 0, **{k: 0 for k in BREAKERS}}
    started = time.monotonic()
    sent = 0
    for msg, kind in plan_messages(rows, lambda: datetime.now(timezone.utc), random.Random(seed),
                                   bad_rate, dup_rate):
        producer.produce(TOPIC, key=str(msg.get("user_id") or ""), value=json.dumps(msg))
        counts[kind] += 1
        sent += 1
        if sent % 1000 == 0:
            producer.poll(0)
            print(json.dumps({"msg": "progress", "sent": sent, "elapsed_sec": round(time.monotonic() - started, 1)}))
        # keep the rate: sleep until this message's planned send time
        delay = sent / events_per_sec - (time.monotonic() - started)
        if delay > 0:
            time.sleep(delay)
    producer.flush(30)
    result = {"day": day, "sent": sent, "seconds": round(time.monotonic() - started, 1), **counts}
    print(json.dumps({"msg": "producer done", **result}))
    return result


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--day", default="2019-10-31")
    p.add_argument("--events-per-sec", type=int, default=200)
    p.add_argument("--max-events", type=int, default=60000)
    p.add_argument("--bad-rate", type=float, default=0.002)
    p.add_argument("--dup-rate", type=float, default=0.002)
    a = p.parse_args()
    run(a.day, a.events_per_sec, a.max_events, a.bad_rate, a.dup_rate)


if __name__ == "__main__":
    main()
