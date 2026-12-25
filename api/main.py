"""FastAPI Data Platform Ops & Telegram Plus Alerting Service.

Owner: Hoàng Anh (Host 1 — 100.121.246.29:8000)

Endpoints:
  GET  /health            -> Liveness probe
  POST /api/v1/records    -> Persists Airflow run event into `ops.pipeline_runs`
                             and broadcasts a formatted alert to Telegram.
  POST /api/v1/daily-kpi  -> Queries `marts.fact_sales_order_lines` (as read-only `analyst`),
                             records a KPI_REPORT entry in `ops.pipeline_runs`,
                             and broadcasts an Executive KPI Digest to Telegram.
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Literal

import psycopg2
import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("telegram_api")

app = FastAPI(title="AdventureWorks DWH Ops & Telegram API", version="1.0.0")


class PipelineRecordIn(BaseModel):
    dag_id: str
    run_id: str
    task_id: str | None = None
    status: Literal["STARTED", "SUCCESS", "WARNING", "FAILED", "KPI_REPORT"]
    rows_loaded: int = 0
    duration_sec: float | None = None
    message: str = ""
    details: dict[str, Any] = Field(default_factory=dict)


class DailyKpiRequest(BaseModel):
    dag_id: str = "aw_elt_pipeline"
    run_id: str = "manual"


def _dwh_conn(role: Literal["loader", "analyst"]):
    host = os.environ.get("DWH_HOST", "100.89.19.62")
    port = int(os.environ.get("DWH_PORT", "15436"))
    dbname = os.environ.get("DWH_DBNAME", "warehouse")
    if role == "loader":
        user = os.environ.get("LOADER_USER", "loader")
        password = os.environ.get("LOADER_PASSWORD", "aw_loader_2026")
    else:
        user = os.environ.get("ANALYST_USER", "analyst")
        password = os.environ.get("ANALYST_PASSWORD", "aw_bi_2026")
    return psycopg2.connect(
        host=host, port=port, dbname=dbname, user=user, password=password, connect_timeout=10
    )


def _send_telegram(text: str) -> bool:
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        logger.warning("TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not set; skipping Telegram push.")
        return False
    resp = requests.post(
        f"https://api.telegram.org/bot{token}/sendMessage",
        json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"},
        timeout=10,
    )
    resp.raise_for_status()
    return True


def _insert_audit_record(rec: PipelineRecordIn) -> int | None:
    try:
        with _dwh_conn("loader") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.pipeline_runs
                        (dag_id, run_id, task_id, status, rows_loaded, duration_sec, message, details)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    RETURNING run_log_id;
                    """,
                    (
                        rec.dag_id,
                        rec.run_id,
                        rec.task_id,
                        rec.status,
                        rec.rows_loaded,
                        rec.duration_sec,
                        rec.message,
                        json.dumps(rec.details),
                    ),
                )
                row_id = cur.fetchone()[0]
            conn.commit()
            return int(row_id)
    except Exception as exc:
        logger.error("Failed to write ops.pipeline_runs: %s", exc)
        return None


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "aw-telegram-api"}


@app.post("/api/v1/records")
def create_record(rec: PipelineRecordIn) -> dict[str, Any]:
    run_log_id = _insert_audit_record(rec)

    icon = {
        "SUCCESS": "✅",
        "WARNING": "⚠️",
        "FAILED": "❌",
        "STARTED": "🚀",
        "KPI_REPORT": "📊",
    }.get(rec.status, "ℹ️")

    lines = [
        f"{icon} *[{rec.status}]* `{rec.dag_id}`",
        f"• Task: `{rec.task_id or 'dag'}`",
        f"• Run ID: `{rec.run_id}`",
        f"• Rows touched: `{rec.rows_loaded:,}`",
    ]
    if rec.duration_sec is not None:
        lines.append(f"• Duration: `{rec.duration_sec:.1f}s`")
    if rec.message:
        lines.append(f"• Details: {rec.message}")

    telegram_sent = False
    try:
        telegram_sent = _send_telegram("\n".join(lines))
    except Exception as exc:
        logger.error("Telegram broadcast failed: %s", exc)

    return {
        "run_log_id": run_log_id,
        "telegram_sent": telegram_sent,
        "status": rec.status,
    }


@app.post("/api/v1/daily-kpi")
def broadcast_daily_kpi(req: DailyKpiRequest) -> dict[str, Any]:
    try:
        with _dwh_conn("analyst") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        MAX(d.date_day)                              AS latest_order_date,
                        COUNT(DISTINCT f.sales_order_id)             AS total_orders,
                        COUNT(*)                                     AS total_lines,
                        ROUND(SUM(f.net_revenue)::numeric, 2)        AS total_revenue,
                        ROUND(SUM(f.gross_profit)::numeric, 2)       AS total_gross_profit,
                        ROUND(
                            CASE WHEN SUM(f.net_revenue) > 0
                                 THEN (SUM(f.gross_profit) / SUM(f.net_revenue)) * 100
                                 ELSE 0 END::numeric, 2
                        )                                            AS gross_margin_pct
                    FROM marts.fact_sales_order_lines f
                    JOIN marts.dim_dates d ON f.order_date_key = d.date_key;
                    """
                )
                row = cur.fetchone()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Failed to query marts KPI: {exc}") from exc

    if not row or row[1] == 0:
        raise HTTPException(status_code=404, detail="No rows found in marts.fact_sales_order_lines")

    kpi = {
        "latest_order_date": str(row[0]),
        "total_orders": int(row[1]),
        "total_lines": int(row[2]),
        "total_revenue": float(row[3]),
        "total_gross_profit": float(row[4]),
        "gross_margin_pct": float(row[5]),
    }

    msg = (
        "📊 *AdventureWorks DWH — Executive KPI Digest*\n"
        f"• Latest Order Date: `{kpi['latest_order_date']}`\n"
        f"• Total Orders: `{kpi['total_orders']:,}` (`{kpi['total_lines']:,}` lines)\n"
        f"• Total Net Revenue: `${kpi['total_revenue']:,.2f}`\n"
        f"• Total Gross Profit: `${kpi['total_gross_profit']:,.2f}`\n"
        f"• Gross Margin: `{kpi['gross_margin_pct']:.2f}%`"
    )

    run_log_id = _insert_audit_record(
        PipelineRecordIn(
            dag_id=req.dag_id,
            run_id=req.run_id,
            task_id="daily_kpi_report",
            status="KPI_REPORT",
            rows_loaded=kpi["total_lines"],
            message=f"Latest date {kpi['latest_order_date']} | Rev ${kpi['total_revenue']:,.2f}",
            details=kpi,
        )
    )

    telegram_sent = False
    try:
        telegram_sent = _send_telegram(msg)
    except Exception as exc:
        logger.error("Telegram KPI broadcast failed: %s", exc)

    return {"run_log_id": run_log_id, "telegram_sent": telegram_sent, "kpi": kpi}
