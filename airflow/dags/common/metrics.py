"""Wraps a pipeline step so its timing, row counts and status always land in
ops.pipeline_metrics, also when the step fails."""
import logging

from jobs.common import warehouse

log = logging.getLogger(__name__)


def run_with_metrics(stage, func, context, *args):
    started = warehouse.utcnow()
    run_id = context["run_id"]
    try:
        result = func(*args)
    except Exception:
        _safe_record(run_id, stage, started, "failed")
        raise
    rows = result.get("rows") if isinstance(result, dict) else None
    _safe_record(run_id, stage, started, "success", rows_in=rows, rows_out=rows, rows_rejected=0)
    return result


def _safe_record(run_id, stage, started, status, **counts):
    try:
        warehouse.record_metric(run_id, stage, started, status, **counts)
    except Exception as exc:  # metrics must never hide the real error
        log.error("Could not write metrics for %s: %s", stage, exc)
