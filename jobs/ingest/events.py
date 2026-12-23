"""Daily ingestion of REES46 events: landing zone -> HDFS raw (as landed).

Incremental: each run copies exactly one day. Idempotent: a rerun overwrites
the same HDFS file, so the day is never duplicated.
"""
import glob
import gzip
import os

from jobs.common import hdfs
from jobs.common.spark_utils import get_logger, log_event

LANDING_DIR = os.environ.get("LANDING_DIR", "/opt/project/data/landing/rees46_events")
RAW_DIR = "/data/rees46/raw/events"

log = get_logger("ingest_events")


def landing_files(event_date: str) -> list[str]:
    return sorted(glob.glob(os.path.join(LANDING_DIR, f"event_date={event_date}", "*.csv.gz")))


def count_rows(path: str) -> int:
    """Data rows in a gzip CSV (header excluded)."""
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return max(sum(1 for _ in fh) - 1, 0)


def ingest_day(event_date: str) -> dict:
    files = landing_files(event_date)
    if not files:
        raise FileNotFoundError(
            f"No landing file for {event_date} in {LANDING_DIR}. Run DAG rees46_prepare_landing first."
        )
    target_dir = f"{RAW_DIR}/event_date={event_date}"
    hdfs.delete(target_dir)  # rerun-safe: replace the whole day
    hdfs.mkdirs(target_dir)

    rows, size = 0, 0
    for i, path in enumerate(files):
        size += hdfs.put_file(path, f"{target_dir}/events_{event_date}_{i:02d}.csv.gz")
        rows += count_rows(path)

    result = {"event_date": event_date, "files": len(files), "rows": rows, "bytes": size}
    log_event(log, "events ingested", stage="ingest_events", **result)
    return result
