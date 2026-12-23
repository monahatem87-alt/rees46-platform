"""SQL Server helpers for operational tables (ops schema): metrics and watermarks."""
import os
from contextlib import contextmanager
from datetime import datetime, timezone

import pyodbc


def connection_string() -> str:
    return (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.environ['DW_HOST']},{os.environ.get('DW_PORT', '1433')};"
        f"DATABASE={os.environ['DW_DATABASE']};UID={os.environ['DW_USER']};"
        f"PWD={os.environ['DW_PASSWORD']};TrustServerCertificate=yes"
    )


@contextmanager
def connect():
    conn = pyodbc.connect(connection_string(), timeout=15, autocommit=True)
    try:
        yield conn
    finally:
        conn.close()


def record_metric(run_id, stage, started_at, status, rows_in=None, rows_out=None, rows_rejected=None):
    """Upsert one row per (run, stage) into ops.pipeline_metrics."""
    finished_at = datetime.now(timezone.utc).replace(tzinfo=None)
    duration = (finished_at - started_at).total_seconds()
    sql = """
    MERGE ops.pipeline_metrics AS t
    USING (SELECT ? AS run_id, ? AS stage) AS s
       ON t.run_id = s.run_id AND t.stage = s.stage
    WHEN MATCHED THEN UPDATE SET started_at = ?, finished_at = ?, status = ?,
         rows_in = ?, rows_out = ?, rows_rejected = ?, duration_sec = ?
    WHEN NOT MATCHED THEN INSERT (run_id, stage, started_at, finished_at, status,
         rows_in, rows_out, rows_rejected, duration_sec)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
    """
    vals = (started_at, finished_at, status, rows_in, rows_out, rows_rejected, round(duration, 2))
    with connect() as conn:
        conn.cursor().execute(sql, (run_id, stage, *vals, run_id, stage, *vals))


def set_watermark(source_name: str, key: str) -> None:
    """Remember the latest loaded key; never moves backwards (reruns of old days are safe)."""
    sql = """
    MERGE ops.watermarks AS t
    USING (SELECT ? AS source_name, ? AS k) AS s ON t.source_name = s.source_name
    WHEN MATCHED AND s.k > t.last_loaded_key THEN
         UPDATE SET last_loaded_key = s.k, updated_at = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN INSERT (source_name, last_loaded_key) VALUES (s.source_name, s.k);
    """
    with connect() as conn:
        conn.cursor().execute(sql, (source_name, key))


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)
