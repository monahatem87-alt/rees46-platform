"""Failure alerts to Telegram. Skipped quietly when the token is not set."""
import logging
import os

import requests

log = logging.getLogger(__name__)


def notify_failure(context):
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    ti = context["task_instance"]
    text = (
        f"Pipeline failed\nDAG: {ti.dag_id}\nTask: {ti.task_id}\n"
        f"Run: {context['run_id']}\nTry: {ti.try_number}\nLog: {ti.log_url}"
    )
    if not token or not chat_id:
        log.warning("Telegram not configured, alert not sent: %s", text)
        return
    api = os.environ.get("TELEGRAM_API_BASE") or "https://api.telegram.org"
    try:
        requests.post(
            f"{api}/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        ).raise_for_status()
        log.info("Telegram alert sent for %s.%s", ti.dag_id, ti.task_id)  # scripts/setup_alerts.ps1 looks for this
    except requests.RequestException as exc:  # an alert must never break the pipeline
        log.error("Telegram alert failed: %s", exc)
