"""FastAPI Data Platform Ops & Telegram Plus Alerting Service.

Owner: Hoàng Anh (Host 1 — 100.121.246.29:8000)

Endpoints:
  GET  /health                  -> Liveness probe (unauthenticated)
  GET  /api/v1/pipeline-health  -> Queries `ops.pipeline_runs` for recent runs & 7-day status summary
  POST /api/v1/records          -> Persists Airflow run/task event into `ops.pipeline_runs`
                                   and optionally broadcasts a formatted alert to Telegram.
  POST /api/v1/daily-kpi        -> Queries `marts.fact_sales_order_lines` (as read-only `analyst`)
                                   for BOTH Latest-Day KPI (+ DoD growth, Net Revenue & Total Due)
                                   and All-Time Cumulative KPI, records KPI_REPORT in
                                   `ops.pipeline_runs`, and broadcasts to Telegram.

Security:
  If `ALERT_API_KEY` is configured in `.env`, all `/api/v1/*` endpoints require a matching
  `X-API-Key` header (constant-time HMAC comparison). If unset, internal Tailscale access is allowed.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
from typing import Any, Literal

import psycopg2
import requests
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("telegram_api")

app = FastAPI(title="AdventureWorks DWH Ops & Telegram API", version="1.2.0")


class PipelineRecordIn(BaseModel):
    dag_id: str
    run_id: str
    task_id: str | None = None
    status: Literal["STARTED", "SUCCESS", "WARNING", "FAILED", "KPI_REPORT"]
    rows_loaded: int = 0
    duration_sec: float | None = None
    message: str = ""
    details: dict[str, Any] = Field(default_factory=dict)
    notify_telegram: bool = True


class DailyKpiRequest(BaseModel):
    dag_id: str = "aw_elt_pipeline"
    run_id: str = "manual"


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Required environment variable '{name}' is not set.")
    return value


def _verify_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
    """Enforce X-API-Key header whenever ALERT_API_KEY is configured in environment."""
    expected = os.environ.get("ALERT_API_KEY", "").strip()
    if not expected:
        return
    if not x_api_key or not hmac.compare_digest(x_api_key, expected):
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header.")


def _dwh_conn(role: Literal["loader", "analyst"]):
    host = os.environ.get("DWH_HOST", "100.89.19.62")
    port = int(os.environ.get("DWH_PORT", "15436"))
    dbname = os.environ.get("DWH_DBNAME", "warehouse")
    if role == "loader":
        user = os.environ.get("LOADER_USER", "loader")
        password = _require_env("LOADER_PASSWORD")
    else:
        user = os.environ.get("ANALYST_USER", "analyst")
        password = _require_env("ANALYST_PASSWORD")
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


def _fmt_dod(pct: float | None) -> str:
    if pct is None:
        return "N/A"
    sign = "+" if pct >= 0 else ""
    arrow = "📈" if pct >= 0 else "📉"
    return f"{arrow} `{sign}{pct:.1f}%`"


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "aw-telegram-api", "version": app.version}


@app.get("/api/v1/pipeline-health", dependencies=[Depends(_verify_api_key)])
def pipeline_health(limit: int = Query(default=20, ge=1, le=100)) -> dict[str, Any]:
    """Return 7-day status counts and recent audit records from `ops.pipeline_runs`."""
    try:
        with _dwh_conn("loader") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT status, COUNT(*)
                    FROM ops.pipeline_runs
                    WHERE created_at >= NOW() - INTERVAL '7 days'
                    GROUP BY status
                    ORDER BY status;
                    """
                )
                summary_7d = {row[0]: int(row[1]) for row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT
                        run_log_id, dag_id, run_id, task_id, status,
                        rows_loaded, duration_sec, message, created_at
                    FROM ops.pipeline_runs
                    ORDER BY created_at DESC, run_log_id DESC
                    LIMIT %s;
                    """,
                    (limit,),
                )
                recent_runs = [
                    {
                        "run_log_id": int(r[0]),
                        "dag_id": r[1],
                        "run_id": r[2],
                        "task_id": r[3],
                        "status": r[4],
                        "rows_loaded": int(r[5] or 0),
                        "duration_sec": float(r[6]) if r[6] is not None else None,
                        "message": r[7],
                        "created_at": r[8].isoformat() if r[8] else None,
                    }
                    for r in cur.fetchall()
                ]
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Failed to query ops.pipeline_runs: {exc}") from exc

    return {
        "summary_7d": summary_7d,
        "recent_count": len(recent_runs),
        "recent_runs": recent_runs,
    }


@app.post("/api/v1/records", dependencies=[Depends(_verify_api_key)])
def create_record(rec: PipelineRecordIn) -> dict[str, Any]:
    run_log_id = _insert_audit_record(rec)

    telegram_sent = False
    if rec.notify_telegram:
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

        try:
            telegram_sent = _send_telegram("\n".join(lines))
        except Exception as exc:
            logger.error("Telegram broadcast failed: %s", exc)

    return {
        "run_log_id": run_log_id,
        "telegram_sent": telegram_sent,
        "status": rec.status,
    }


@app.post("/api/v1/daily-kpi", dependencies=[Depends(_verify_api_key)])
def broadcast_daily_kpi(req: DailyKpiRequest) -> dict[str, Any]:
    kpi_sql = """
        WITH daily_agg AS (
            SELECT
                d.date_day                                      AS order_date,
                COUNT(DISTINCT f.sales_order_id)                AS orders,
                COUNT(*)                                        AS lines,
                ROUND(SUM(f.net_revenue)::numeric, 2)           AS revenue,
                ROUND(SUM(f.allocated_total_due)::numeric, 2)   AS total_due,
                ROUND(SUM(f.gross_profit)::numeric, 2)          AS gross_profit
            FROM marts.fact_sales_order_lines f
            JOIN marts.dim_dates d ON f.order_date_key = d.date_key
            WHERE d.date_key <> -1
            GROUP BY d.date_day
        ),
        ranked AS (
            SELECT
                *,
                ROW_NUMBER() OVER (ORDER BY order_date DESC) AS rn
            FROM daily_agg
        ),
        latest AS (SELECT * FROM ranked WHERE rn = 1),
        prev   AS (SELECT * FROM ranked WHERE rn = 2),
        all_time AS (
            SELECT
                COUNT(DISTINCT f.sales_order_id)                AS total_orders,
                COUNT(*)                                        AS total_lines,
                ROUND(SUM(f.net_revenue)::numeric, 2)           AS total_revenue,
                ROUND(SUM(f.allocated_total_due)::numeric, 2)   AS total_due,
                ROUND(SUM(f.gross_profit)::numeric, 2)          AS total_gross_profit
            FROM marts.fact_sales_order_lines f
        )
        SELECT
            l.order_date                                        AS latest_order_date,
            l.orders                                            AS latest_orders,
            l.lines                                             AS latest_lines,
            l.revenue                                           AS latest_revenue,
            l.total_due                                         AS latest_total_due,
            l.gross_profit                                      AS latest_gross_profit,
            ROUND(
                CASE WHEN l.revenue > 0
                     THEN (l.gross_profit / l.revenue) * 100
                     ELSE 0 END::numeric, 2
            )                                                   AS latest_margin_pct,
            p.order_date                                        AS prev_order_date,
            p.orders                                            AS prev_orders,
            p.revenue                                           AS prev_revenue,
            ROUND(
                CASE WHEN p.revenue IS NOT NULL AND p.revenue > 0
                     THEN ((l.revenue - p.revenue) / p.revenue) * 100
                     ELSE NULL END::numeric, 2
            )                                                   AS revenue_dod_pct,
            ROUND(
                CASE WHEN p.orders IS NOT NULL AND p.orders > 0
                     THEN ((l.orders - p.orders)::numeric / p.orders) * 100
                     ELSE NULL END::numeric, 2
            )                                                   AS orders_dod_pct,
            a.total_orders,
            a.total_lines,
            a.total_revenue,
            a.total_due,
            a.total_gross_profit,
            ROUND(
                CASE WHEN a.total_revenue > 0
                     THEN (a.total_gross_profit / a.total_revenue) * 100
                     ELSE 0 END::numeric, 2
            )                                                   AS total_margin_pct
        FROM latest l
        LEFT JOIN prev p ON TRUE
        CROSS JOIN all_time a;
    """
    try:
        with _dwh_conn("analyst") as conn:
            with conn.cursor() as cur:
                cur.execute(kpi_sql)
                row = cur.fetchone()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Failed to query marts KPI: {exc}") from exc

    if not row or row[12] == 0:
        raise HTTPException(status_code=404, detail="No rows found in marts.fact_sales_order_lines")

    kpi = {
        "latest_order_date": str(row[0]),
        "latest_day": {
            "orders": int(row[1]),
            "lines": int(row[2]),
            "net_revenue": float(row[3]),
            "total_due": float(row[4]),
            "gross_profit": float(row[5]),
            "gross_margin_pct": float(row[6]),
            "prev_order_date": str(row[7]) if row[7] else None,
            "prev_orders": int(row[8]) if row[8] is not None else None,
            "prev_revenue": float(row[9]) if row[9] is not None else None,
            "revenue_dod_pct": float(row[10]) if row[10] is not None else None,
            "orders_dod_pct": float(row[11]) if row[11] is not None else None,
        },
        "cumulative": {
            "total_orders": int(row[12]),
            "total_lines": int(row[13]),
            "total_revenue": float(row[14]),
            "total_due": float(row[15]),
            "total_gross_profit": float(row[16]),
            "gross_margin_pct": float(row[17]),
        },
    }

    ld = kpi["latest_day"]
    cum = kpi["cumulative"]
    prev_label = f" (vs `{ld['prev_order_date']}`)" if ld["prev_order_date"] else ""

    msg = (
        "📊 *AdventureWorks DWH — Executive KPI Digest*\n\n"
        f"📅 *Latest Day (`{kpi['latest_order_date']}`)*{prev_label}\n"
        f"• Orders: `{ld['orders']:,}` ({ld['lines']:,} lines) | DoD: {_fmt_dod(ld['orders_dod_pct'])}\n"
        f"• Net Revenue: `${ld['net_revenue']:,.2f}` | DoD: {_fmt_dod(ld['revenue_dod_pct'])}\n"
        f"• Total Due (incl. Tax & Freight): `${ld['total_due']:,.2f}`\n"
        f"• Gross Profit: `${ld['gross_profit']:,.2f}` (`{ld['gross_margin_pct']:.2f}%` margin)\n\n"
        "🏦 *All-Time Cumulative DWH*\n"
        f"• Total Orders: `{cum['total_orders']:,}` (`{cum['total_lines']:,}` lines)\n"
        f"• Total Net Revenue: `${cum['total_revenue']:,.2f}`\n"
        f"• Total Due (incl. Tax & Freight): `${cum['total_due']:,.2f}`\n"
        f"• Total Gross Profit: `${cum['total_gross_profit']:,.2f}` (`{cum['gross_margin_pct']:.2f}%` margin)"
    )

    run_log_id = _insert_audit_record(
        PipelineRecordIn(
            dag_id=req.dag_id,
            run_id=req.run_id,
            task_id="daily_kpi_report",
            status="KPI_REPORT",
            rows_loaded=ld["lines"],
            message=(
                f"Latest {kpi['latest_order_date']}: {ld['orders']} orders, "
                f"Net ${ld['net_revenue']:,.2f} / TotalDue ${ld['total_due']:,.2f} | "
                f"All-time Net: ${cum['total_revenue']:,.2f}"
            ),
            details=kpi,
            notify_telegram=False,
        )
    )

    telegram_sent = False
    try:
        telegram_sent = _send_telegram(msg)
    except Exception as exc:
        logger.error("Telegram KPI broadcast failed: %s", exc)

    return {"run_log_id": run_log_id, "telegram_sent": telegram_sent, "kpi": kpi}
