"""Alerting & audit-record helpers for Airflow -> FastAPI -> Telegram Plus.

Owner: Hoàng Anh (Lead / DE Platform)

Primary path: POST to FastAPI (`ALERT_API_URL`) which persists into `ops.pipeline_runs`
and broadcasts to Telegram.
Fallback path: if FastAPI is unreachable, sends directly to Telegram Bot API so alerts
are never silently dropped.
"""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)


def _send_telegram_direct(text: str) -> None:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        logger.warning("Telegram credentials not configured; skipping direct alert.")
        return
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"},
            timeout=10,
        )
        resp.raise_for_status()
    except Exception as exc:
        logger.error("Direct Telegram fallback failed: %s", exc)


def record_pipeline_event(
    dag_id: str,
    run_id: str,
    status: str,
    task_id: str | None = None,
    rows_loaded: int = 0,
    duration_sec: float | None = None,
    message: str = "",
    details: dict[str, Any] | None = None,
) -> None:
    """Send a pipeline event to FastAPI (/api/v1/records) with Telegram fallback."""
    api_url = os.environ.get("ALERT_API_URL", "").rstrip("/")
    payload = {
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "status": status,
        "rows_loaded": rows_loaded,
        "duration_sec": duration_sec,
        "message": message,
        "details": details or {},
    }

    if api_url:
        try:
            resp = requests.post(f"{api_url}/api/v1/records", json=payload, timeout=15)
            resp.raise_for_status()
            return
        except Exception as exc:
            logger.warning("FastAPI alert endpoint unreachable (%s); using Telegram fallback.", exc)

    icon = {"SUCCESS": "✅", "WARNING": "⚠️", "FAILED": "❌"}.get(status, "ℹ️")
    fallback_msg = (
        f"{icon} *{status}* | `{dag_id}`\n"
        f"• Task: `{task_id or 'dag'}`\n"
        f"• Run: `{run_id}`\n"
        f"• Rows: `{rows_loaded}`\n"
        f"• Note: {message}"
    )
    _send_telegram_direct(fallback_msg)


def trigger_daily_kpi_report(dag_id: str, run_id: str) -> None:
    """Ask FastAPI (/api/v1/daily-kpi) to query `marts` and broadcast KPI summary."""
    api_url = os.environ.get("ALERT_API_URL", "").rstrip("/")
    if not api_url:
        logger.info("ALERT_API_URL not set; skipping daily KPI broadcast.")
        return
    try:
        resp = requests.post(
            f"{api_url}/api/v1/daily-kpi",
            json={"dag_id": dag_id, "run_id": run_id},
            timeout=20,
        )
        resp.raise_for_status()
    except Exception as exc:
        logger.warning("Failed to trigger daily KPI report: %s", exc)


def on_task_failure(context: dict[str, Any]) -> None:
    """Airflow callback attached to DAG default_args for immediate Tier-3 Red Alerts."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    record_pipeline_event(
        dag_id=ti.dag_id if ti else "unknown_dag",
        run_id=dag_run.run_id if dag_run else "unknown_run",
        task_id=ti.task_id if ti else "unknown_task",
        status="FAILED",
        message=str(exc)[:500] if exc else "Task failed without exception message",
    )
