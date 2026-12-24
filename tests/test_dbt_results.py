"""Unit tests for reading dbt's run_results.json (no database needed)."""
import json

from jobs.common import dbt_results


def write_results(tmp_path, results):
    (tmp_path / "run_results.json").write_text(json.dumps({"results": results}))
    return str(tmp_path)


def test_load_and_summarize(tmp_path):
    path = write_results(tmp_path, [
        {"unique_id": "model.rees46.fct_events", "status": "success", "execution_time": 2.5},
        {"unique_id": "seed.rees46.dim_event_type", "status": "success", "execution_time": 0.2},
        {"unique_id": "test.rees46.unique_fct_events_event_id.abc", "status": "pass",
         "execution_time": 0.1, "failures": 0},
        {"unique_id": "test.rees46.not_null_x.def", "status": "warn", "execution_time": 0.1, "failures": 2},
        {"unique_id": "test.rees46.relationships_y.ghi", "status": "fail", "execution_time": 0.3,
         "failures": 7, "message": "Got 7 results"},
    ])
    rows = dbt_results.load_run_results(path)
    assert [r["resource_type"] for r in rows] == ["model", "seed", "test", "test", "test"]
    assert rows[4]["failures"] == 7 and rows[4]["message"] == "Got 7 results"
    summary = dbt_results.summarize(rows)
    assert summary == {"nodes": 5, "models": 1, "tests": 3, "tests_pass": 1, "tests_warn": 1,
                       "tests_fail": 1, "errors": 0, "model_seconds": 2.5, "test_seconds": 0.5}


def test_empty_results(tmp_path):
    rows = dbt_results.load_run_results(write_results(tmp_path, []))
    assert rows == [] and dbt_results.summarize(rows)["tests"] == 0
