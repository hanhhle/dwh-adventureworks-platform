"""Master E2E ELT DAG: AdventureWorks OLTP (3NF) -> dlt raw_aw -> dbt Build & SCD2 -> Telegram API.

Owner: Giang (DE #2 - Orchestration & dbt) + Lan (Extract) + Hoàng Anh (Alerting)

Pipeline flow (11 tasks with 3-Tier Data Quality Gates & Granular Audit Logging):
    check_connections
        >> extract_load_aw_incremental (16 tables via dlt merge on modifieddate; supports full_refresh)
        >> dbt_deps
        >> dbt_source_freshness        (SLA check on transactional tables -> Tier-2 Warning on stale)
        >> dbt_build_staging           (source tests + 16 staging views + staging tests)
        >> dbt_build_intermediate      (3 intermediate views + intermediate tests)
        >> dbt_snapshot                (SCD Type 2 snap_products -> snapshots schema)
        >> dbt_build_marts             (incremental fact + 8 dims + 3 analytics marts + reconciliation tests)
        >> verify_data_quality_warnings(Tier-2 Soft Warning Gate: 0 new rows, orphan -1 keys, negative margin)
        >> dbt_docs_generate
        >> notify_success_and_kpi      (Tier-1 Success + Executive KPI Digest with Net Revenue & Total Due)

Manual Full-Refresh (e.g., after running `simulator.reset_simulated_data()`):
    Trigger DAG with config JSON: {"full_refresh": true}
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, task

from include.extract_aw import run_adventureworks_el
from include.notify import (
    on_task_execute,
    on_task_failure,
    on_task_success,
    record_pipeline_event,
    trigger_daily_kpi_report,
)

DBT_PROJECT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt"))
DBT_EXECUTABLE = os.environ.get("DBT_EXECUTABLE", "/opt/dbt-venv/bin/dbt")
DBT_TARGET = os.environ.get("DBT_TARGET", "prod")
DBT_DOCS_DIR = Path(os.environ.get("DBT_DOCS_PUBLISH_DIR", "/opt/airflow/dbt_docs"))


def _run_dbt(args: list[str]) -> str:
    cmd = [
        DBT_EXECUTABLE,
        *args,
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--target",
        DBT_TARGET,
    ]
    proc = subprocess.run(
        cmd,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    if proc.stdout:
        print(proc.stdout)
    if proc.stderr:
        print(proc.stderr)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt command failed ({' '.join(args)}):\n{proc.stdout[-1200:]}")
    return proc.stdout


def _to_psycopg_dsn(conn_id: str) -> str:
    """Convert Airflow connection URI into a clean postgresql:// DSN for psycopg2/dlt."""
    uri = PostgresHook(postgres_conn_id=conn_id).get_uri()
    return uri.replace("postgres://", "postgresql://", 1)


def _is_full_refresh(context: dict[str, Any]) -> bool:
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    return bool(conf.get("full_refresh", False))


with DAG(
    dag_id="aw_elt_pipeline",
    description="End-to-End ELT: AdventureWorks 3NF -> dlt raw_aw -> dbt Incremental & SCD2 -> 3-Tier Alerting.",
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",  # Daily at 07:00
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_execute_callback": on_task_execute,
        "on_success_callback": on_task_success,
        "on_failure_callback": on_task_failure,
    },
    tags=["adventureworks", "elt", "dlt", "dbt", "star-schema", "scd2", "incremental"],
) as dag:

    @task
    def check_connections() -> dict[str, str]:
        """Fail fast if Tailscale VPN or either Postgres host is unreachable."""
        for conn_id in ("aw_source", "aw_warehouse_loader", "aw_warehouse_dbt"):
            res = PostgresHook(postgres_conn_id=conn_id).get_first("SELECT 1;")
            if not res or res[0] != 1:
                raise ConnectionError(f"Connection probe failed for {conn_id}")
        return {"status": "all_connections_ok"}

    @task
    def extract_load_aw_incremental(**context) -> dict[str, int]:
        """Extract all 16 selected AdventureWorks tables via dlt into `raw_aw`.

        Pass `{"full_refresh": true}` in DAG Trigger Conf to replace tables cleanly
        (purging hard-deleted rows after demo resets).
        """
        full_refresh = _is_full_refresh(context)
        source_dsn = _to_psycopg_dsn("aw_source")
        warehouse_dsn = _to_psycopg_dsn("aw_warehouse_loader")
        counts = run_adventureworks_el(
            source_dsn=source_dsn,
            warehouse_dsn=warehouse_dsn,
            full_refresh=full_refresh,
        )
        print(f"Extracted row counts per table (full_refresh={full_refresh}):", counts)
        return counts

    @task
    def dbt_deps() -> None:
        _run_dbt(["deps"])

    @task
    def dbt_source_freshness(**context) -> list[str]:
        """Check ingestion SLA freshness on active transactional tables in `raw_aw`.

        Emits a Tier-2 ⚠️ WARNING alert if any source exceeds `warn_after` (24h).
        """
        stdout = _run_dbt(["source", "freshness"])
        stale_tables: list[str] = []

        sources_json = DBT_PROJECT_DIR / "target" / "sources.json"
        if sources_json.exists():
            try:
                data = json.loads(sources_json.read_text(encoding="utf-8"))
                for result in data.get("results", []):
                    if str(result.get("status", "")).lower() == "warn":
                        stale_tables.append(str(result.get("unique_id", "unknown_source")))
            except Exception as exc:
                print(f"Could not parse target/sources.json: {exc}")
        elif "WARN" in stdout:
            stale_tables.append("adventureworks (see Airflow logs)")

        if stale_tables:
            dag_run = context.get("dag_run")
            record_pipeline_event(
                dag_id="aw_elt_pipeline",
                run_id=dag_run.run_id if dag_run else "manual",
                task_id="dbt_source_freshness",
                status="WARNING",
                message=f"Source freshness SLA warning (>24h stale): {', '.join(stale_tables)}",
                details={"stale_sources": stale_tables},
                notify_telegram=True,
            )
        return stale_tables

    @task
    def dbt_build_staging() -> None:
        """Run source PK tests + build & test all 16 staging views (stops early on error)."""
        _run_dbt(
            [
                "build",
                "--select",
                "source:adventureworks",
                "path:models/staging",
                "--indirect-selection",
                "cautious",
            ]
        )

    @task
    def dbt_build_intermediate() -> None:
        """Build & test all 3 intermediate views before snapshotting or refreshing marts."""
        _run_dbt(
            [
                "build",
                "--select",
                "path:models/intermediate",
                "--indirect-selection",
                "cautious",
            ]
        )

    @task
    def dbt_snapshot() -> None:
        """Capture SCD Type 2 history (`snap_products`) into the `snapshots` schema."""
        _run_dbt(["snapshot"])

    @task
    def dbt_build_marts(**context) -> None:
        """Build all Star Schema core & analytics marts + run FK & reconciliation tests."""
        args = [
            "build",
            "--select",
            "path:models/marts",
            "test_type:singular",
            "--indirect-selection",
            "cautious",
        ]
        if _is_full_refresh(context):
            args.append("--full-refresh")
        _run_dbt(args)

    @task
    def verify_data_quality_warnings(
        extract_counts: dict[str, int],
        **context,
    ) -> dict[str, Any]:
        """Tier-2 Soft Data Quality Gate (Orange/Yellow Alert — logs & notifies without halting DAG).

        Checks:
          1. Zero new orders fetched during incremental extraction.
          2. Unexpected Unknown ('-1') orphan keys in `fact_sales_order_lines`
             (excludes legitimate Online B2C `salesperson_key = '-1'`).
          3. Negative-margin order lines (`gross_profit < 0`) on the latest order date.
        """
        full_refresh = _is_full_refresh(context)
        warnings_found: list[str] = []

        orders_touched = int(extract_counts.get("salesorderheader", 0))
        if not full_refresh and orders_touched == 0:
            warnings_found.append(
                "Zero rows touched in `salesorderheader` during incremental extract (no new orders since last watermark)."
            )

        hook = PostgresHook(postgres_conn_id="aw_warehouse_dbt")
        orphan_row = hook.get_first(
            """
            SELECT
                COUNT(*) FILTER (WHERE f.order_date_key = -1)                                     AS orphan_order_date,
                COUNT(*) FILTER (WHERE f.product_key = '-1')                                      AS orphan_product,
                COUNT(*) FILTER (WHERE f.customer_key = '-1')                                     AS orphan_customer,
                COUNT(*) FILTER (WHERE f.territory_key = '-1')                                    AS orphan_territory,
                COUNT(*) FILTER (WHERE f.ship_geography_key = '-1')                               AS orphan_geography,
                COUNT(*) FILTER (WHERE f.promotion_key = '-1')                                    AS orphan_promotion,
                COUNT(*) FILTER (WHERE f.channel_key = '-1')                                      AS orphan_channel,
                COUNT(*) FILTER (WHERE ch.is_online_order = false AND f.salesperson_key = '-1')   AS orphan_b2b_salesperson
            FROM marts.fact_sales_order_lines f
            LEFT JOIN marts.dim_channel ch ON f.channel_key = ch.channel_key;
            """
        )

        orphan_keys = {}
        if orphan_row:
            labels = (
                "orphan_order_date",
                "orphan_product",
                "orphan_customer",
                "orphan_territory",
                "orphan_geography",
                "orphan_promotion",
                "orphan_channel",
                "orphan_b2b_salesperson",
            )
            orphan_keys = {k: int(v or 0) for k, v in zip(labels, orphan_row) if int(v or 0) > 0}
            if orphan_keys:
                warnings_found.append(f"Unresolved '-1' orphan keys detected: {orphan_keys}")

        neg_margin_row = hook.get_first(
            """
            WITH latest_day AS (
                SELECT MAX(order_date_key) AS max_date_key
                FROM marts.fact_sales_order_lines
                WHERE order_date_key <> -1
            )
            SELECT
                COUNT(*) FILTER (WHERE f.gross_profit < 0)                 AS neg_margin_lines,
                COALESCE(ROUND(SUM(f.gross_profit) FILTER (WHERE f.gross_profit < 0)::numeric, 2), 0)
                                                                           AS neg_margin_loss
            FROM marts.fact_sales_order_lines f
            CROSS JOIN latest_day ld
            WHERE f.order_date_key = ld.max_date_key;
            """
        )
        neg_margin_lines = int(neg_margin_row[0] or 0) if neg_margin_row else 0
        neg_margin_loss = float(neg_margin_row[1] or 0) if neg_margin_row else 0.0
        if neg_margin_lines > 0:
            warnings_found.append(
                f"Latest day has {neg_margin_lines} order line(s) sold below standard cost "
                f"(gross profit impact: ${neg_margin_loss:,.2f})."
            )

        summary = {
            "warning_count": len(warnings_found),
            "warnings": warnings_found,
            "orphan_keys": orphan_keys,
            "latest_day_neg_margin_lines": neg_margin_lines,
            "latest_day_neg_margin_loss": neg_margin_loss,
        }

        if warnings_found:
            dag_run = context.get("dag_run")
            record_pipeline_event(
                dag_id="aw_elt_pipeline",
                run_id=dag_run.run_id if dag_run else "manual",
                task_id="verify_data_quality_warnings",
                status="WARNING",
                rows_loaded=sum(extract_counts.values()),
                message=" | ".join(warnings_found),
                details=summary,
                notify_telegram=True,
            )
        return summary

    @task
    def dbt_docs_generate() -> None:
        """Generate dbt Data Catalog & Lineage graph into /opt/airflow/dbt_docs."""
        _run_dbt(["docs", "generate"])
        DBT_DOCS_DIR.mkdir(parents=True, exist_ok=True)
        target_dir = DBT_PROJECT_DIR / "target"
        for fname in ("index.html", "manifest.json", "catalog.json"):
            src = target_dir / fname
            if src.exists():
                shutil.copy2(src, DBT_DOCS_DIR / fname)

    @task
    def notify_success_and_kpi(
        extract_counts: dict[str, int],
        dq_summary: dict[str, Any],
        **context,
    ) -> None:
        """Persist DAG-level audit record into `ops.pipeline_runs` and broadcast Telegram KPIs."""
        dag_run = context.get("dag_run")
        run_id = dag_run.run_id if dag_run else "manual"
        full_refresh = _is_full_refresh(context)
        total_rows = sum(extract_counts.values())

        duration_sec = None
        if dag_run and dag_run.start_date:
            duration_sec = round(
                (datetime.now(dag_run.start_date.tzinfo) - dag_run.start_date).total_seconds(),
                2,
            )

        mode_label = "FULL-REFRESH" if full_refresh else "INCREMENTAL"
        warn_count = int(dq_summary.get("warning_count", 0))
        record_pipeline_event(
            dag_id="aw_elt_pipeline",
            run_id=run_id,
            task_id="notify_success_and_kpi",
            status="SUCCESS",
            rows_loaded=total_rows,
            duration_sec=duration_sec,
            message=(
                f"ELT [{mode_label}] + SCD2 + Analytics Marts completed across 16 tables "
                f"(orders touched: {extract_counts.get('salesorderheader', 0)}, "
                f"order lines touched: {extract_counts.get('salesorderdetail', 0)}, "
                f"soft warnings: {warn_count})."
            ),
            details={"mode": mode_label, "table_counts": extract_counts, "dq_warnings": dq_summary},
            notify_telegram=True,
        )
        trigger_daily_kpi_report(dag_id="aw_elt_pipeline", run_id=run_id)

    t_check = check_connections()
    t_el = extract_load_aw_incremental()
    t_deps = dbt_deps()
    t_fresh = dbt_source_freshness()
    t_stg = dbt_build_staging()
    t_int = dbt_build_intermediate()
    t_snap = dbt_snapshot()
    t_marts = dbt_build_marts()
    t_dq_warn = verify_data_quality_warnings(t_el)
    t_docs = dbt_docs_generate()
    t_notify = notify_success_and_kpi(t_el, t_dq_warn)

    (
        t_check
        >> t_el
        >> t_deps
        >> t_fresh
        >> t_stg
        >> t_int
        >> t_snap
        >> t_marts
        >> t_dq_warn
        >> t_docs
        >> t_notify
    )
