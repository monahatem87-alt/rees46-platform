"""Daily exchange rates from the Frankfurter API -> HDFS raw (JSON, as received).

The API is called here, never from inside Spark. Timeouts and retries with
backoff protect the pipeline from a slow or flaky API.
"""
import json
import os
import time

import requests

from jobs.common import hdfs
from jobs.common.spark_utils import get_logger, log_event

API_URL = os.environ.get("FX_API_URL", "https://api.frankfurter.dev/v2/rates")
RAW_DIR = "/data/rees46/raw/fx"

log = get_logger("ingest_fx")


def fetch_rates(rate_date: str, base: str, quotes: str, retries: int = 3, backoff: float = 2.0) -> dict:
    params = {"date": rate_date, "base": base, "quotes": quotes}
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(API_URL, params=params, timeout=15)
            resp.raise_for_status()
            payload = resp.json()
            if not payload:
                raise ValueError("empty response")
            return payload
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            log_event(log, "fx request failed", stage="ingest_fx", attempt=attempt, error=str(exc))
            if attempt < retries:
                time.sleep(backoff ** attempt)
    raise RuntimeError(f"Frankfurter API failed after {retries} attempts: {last_error}")


def ingest_day(rate_date: str) -> dict:
    base = os.environ.get("FX_BASE", "USD")
    quotes = os.environ.get("FX_QUOTES", "EUR,GBP")
    payload = fetch_rates(rate_date, base, quotes)
    record = {
        "requested_date": rate_date,
        "base": base,
        "quotes": quotes,
        "source": API_URL,
        "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "response": payload,  # kept exactly as received; parsed in silver
    }
    target = f"{RAW_DIR}/rate_date={rate_date}/rates.json"
    size = hdfs.put_bytes(json.dumps(record).encode("utf-8"), target)
    result = {"rate_date": rate_date, "bytes": size}
    log_event(log, "fx ingested", stage="ingest_fx", **result)
    return result
