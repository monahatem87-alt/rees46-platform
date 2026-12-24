"""Read dbt's run_results.json and store one row per model/test in ops.dbt_results.

Every Airflow run then leaves a record of how long each model took and which
tests passed, warned or failed: the data-quality history of the pipeline.
"""
import json
import os
from pathlib import Path


def load_run_results(target_path: str | None = None) -> list[dict]:
    path = Path(target_path or os.environ.get("DBT_TARGET_PATH", "target")) / "run_results.json"
    data = json.loads(path.read_text())
    rows = []
    for r in data.get("results", []):
        unique_id = r["unique_id"]
        rows.append({
            "unique_id": unique_id[:300],
            "resource_type": unique_id.split(".", 1)[0],
            "status": str(r.get("status")),
            "execution_time_sec": round(float(r.get("execution_time") or 0), 3),
            "failures": r.get("failures"),
            "message": (r.get("message") or "")[:1000],
        })
    return rows


def summarize(rows: list[dict]) -> dict:
    tests = [r for r in rows if r["resource_type"] == "test"]
    return {
        "nodes": len(rows),
        "models": sum(r["resource_type"] == "model" for r in rows),
        "tests": len(tests),
        "tests_pass": sum(r["status"] == "pass" for r in tests),
        "tests_warn": sum(r["status"] == "warn" for r in tests),
        "tests_fail": sum(r["status"] in ("fail", "error") for r in tests),
        "errors": sum(r["status"] == "error" for r in rows),
        "model_seconds": round(sum(r["execution_time_sec"] for r in rows if r["resource_type"] == "model"), 2),
        "test_seconds": round(sum(r["execution_time_sec"] for r in tests), 2),
    }


def save(run_id: str, rows: list[dict]) -> None:
    from jobs.common import warehouse  # needs pyodbc, only present in the Airflow image

    with warehouse.connect() as conn:
        cur = conn.cursor()
        cur.execute("DELETE FROM ops.dbt_results WHERE run_id = ?", run_id)
        if rows:
            cur.fast_executemany = True
            cur.executemany(
                "INSERT INTO ops.dbt_results (run_id, unique_id, resource_type, status, "
                "execution_time_sec, failures, message) VALUES (?, ?, ?, ?, ?, ?, ?)",
                [(run_id, r["unique_id"], r["resource_type"], r["status"], r["execution_time_sec"],
                  r["failures"], r["message"]) for r in rows],
            )
