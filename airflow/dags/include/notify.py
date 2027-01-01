"""Alerting & granular audit-record helpers for Airflow -> FastAPI -> Telegram Plus.

Owner: Hoàng Anh (Lead / DE Platform)

Primary path: POST to FastAPI (`ALERT_API_URL`) which persists into `ops.pipeline_runs`
and optionally broadcasts to Telegram.
Fallback path: if FastAPI is unreachable and `notify_telegram=True`, sends directly
to Telegram Bot API so alerts are never silently dropped.

Three-tier notification model:
  - Tier 1 (✅ SUCCESS / 📊 KPI_REPORT): End-of-DAG summary & Executive KPI Digest
  - Tier 2 (⚠️ WARNING): Soft anomalies (freshness warn, 0 new rows, orphan keys, negative margin)
  - Tier 3 (❌ FAILED): Hard task/test failure via `on_task_failure` callback
  - Granular Audit (DB-only, `notify_telegram=False`): `on_task_execute` & `on_task_success`
"""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)


def _api_headers() -> dict[str, str]:
    api_key = os.environ.get("ALERT_API_KEY", "").strip()
    return {"X-API-Key": api_key} if api_key else {}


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
    notify_telegram: bool = True,
) -> None:
    """Send a pipeline event to FastAPI (/api/v1/records) with optional Telegram fallback."""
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
        "notify_telegram": notify_telegram,
    }

    if api_url:
        try:
            resp = requests.post(
                f"{api_url}/api/v1/records",
                json=payload,
                headers=_api_headers(),
                timeout=15,
            )
            resp.raise_for_status()
            return
        except Exception as exc:
            logger.warning("FastAPI alert endpoint unreachable (%s).", exc)

    if not notify_telegram:
        return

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
            headers=_api_headers(),
            timeout=20,
        )
        resp.raise_for_status()
    except Exception as exc:
        logger.warning("Failed to trigger daily KPI report: %s", exc)


def on_task_execute(context: dict[str, Any]) -> None:
    """Granular audit callback: records task STARTED in `ops.pipeline_runs` (DB-only)."""
    try:
        ti = context.get("task_instance")
        dag_run = context.get("dag_run")
        record_pipeline_event(
            dag_id=ti.dag_id if ti else "unknown_dag",
            run_id=dag_run.run_id if dag_run else "unknown_run",
            task_id=ti.task_id if ti else "unknown_task",
            status="STARTED",
            message=f"Task started (try #{getattr(ti, 'try_number', 1)}).",
            notify_telegram=False,
        )
    except Exception as exc:
        logger.warning("on_task_execute audit logging failed safely: %s", exc)


def on_task_success(context: dict[str, Any]) -> None:
    """Granular audit callback: records task SUCCESS in `ops.pipeline_runs` (DB-only)."""
    try:
        ti = context.get("task_instance")
        dag_run = context.get("dag_run")
        task_id = ti.task_id if ti else "unknown_task"
        # Final summary task records its own rich DAG-level SUCCESS + Telegram message.
        if task_id == "notify_success_and_kpi":
            return

        duration_sec = None
        if ti and getattr(ti, "duration", None) is not None:
            duration_sec = round(float(ti.duration), 2)

        record_pipeline_event(
            dag_id=ti.dag_id if ti else "unknown_dag",
            run_id=dag_run.run_id if dag_run else "unknown_run",
            task_id=task_id,
            status="SUCCESS",
            duration_sec=duration_sec,
            message="Task completed successfully.",
            notify_telegram=False,
        )
    except Exception as exc:
        logger.warning("on_task_success audit logging failed safely: %s", exc)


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
        notify_telegram=True,
    )
