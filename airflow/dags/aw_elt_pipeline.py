"""Master E2E ELT DAG: AdventureWorks OLTP (3NF) -> dlt raw_aw -> dbt Build & SCD2 -> Telegram API.

Owner: Giang (DE #2 - Orchestration & dbt) + Lan (Extract) + Hoàng Anh (Alerting)

Pipeline flow (10 tasks with layer-by-layer Data Quality Gates):
    check_connections
        >> extract_load_aw_incremental (16 tables via dlt merge on modifieddate)
        >> dbt_deps
        >> dbt_source_freshness        (SLA check on transactional tables in raw_aw)
        >> dbt_build_staging           (source tests + 16 staging views + staging tests)
        >> dbt_build_intermediate      (3 intermediate views + tests)
        >> dbt_snapshot                (SCD Type 2 snap_products -> snapshots schema)
        >> dbt_build_marts             (2 facts + 8 dims + FK & reconciliation tests)
        >> dbt_docs_generate
        >> notify_success_and_kpi
"""

from __future__ import annotations

import os
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, task

from include.extract_aw import run_adventureworks_el
from include.notify import on_task_failure, record_pipeline_event, trigger_daily_kpi_report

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


with DAG(
    dag_id="aw_elt_pipeline",
    description="End-to-End ELT: AdventureWorks 3NF -> dlt raw_aw -> dbt Build & SCD2 -> Telegram API.",
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",  # Daily at 07:00
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": on_task_failure,
    },
    tags=["adventureworks", "elt", "dlt", "dbt", "star-schema", "scd2"],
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
    def extract_load_aw_incremental() -> dict[str, int]:
        """Extract all 16 selected AdventureWorks tables incrementally via dlt into `raw_aw`."""
        source_dsn = _to_psycopg_dsn("aw_source")
        warehouse_dsn = _to_psycopg_dsn("aw_warehouse_loader")
        counts = run_adventureworks_el(source_dsn=source_dsn, warehouse_dsn=warehouse_dsn)
        print("Extracted row counts per table:", counts)
        return counts

    @task
    def dbt_deps() -> None:
        _run_dbt(["deps"])

    @task
    def dbt_source_freshness() -> None:
        """Check ingestion SLA freshness on active transactional tables in `raw_aw`."""
        _run_dbt(["source", "freshness"])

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
    def dbt_build_marts() -> None:
        """Build all 10 Star Schema tables + run all FK & singular reconciliation tests."""
        _run_dbt(
            [
                "build",
                "--select",
                "path:models/marts",
                "test_type:singular",
                "--indirect-selection",
                "cautious",
            ]
        )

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
    def notify_success_and_kpi(extract_counts: dict[str, int], **context) -> None:
        """Persist audit record into `ops.pipeline_runs` and broadcast Telegram summary + KPIs."""
        dag_run = context.get("dag_run")
        run_id = dag_run.run_id if dag_run else "manual"
        total_rows = sum(extract_counts.values())

        duration_sec = None
        if dag_run and dag_run.start_date:
            duration_sec = round(
                (datetime.now(dag_run.start_date.tzinfo) - dag_run.start_date).total_seconds(),
                2,
            )

        record_pipeline_event(
            dag_id="aw_elt_pipeline",
            run_id=run_id,
            task_id="notify_success_and_kpi",
            status="SUCCESS",
            rows_loaded=total_rows,
            duration_sec=duration_sec,
            message=(
                f"ELT + SCD2 build completed cleanly across 16 tables "
                f"(orders touched: {extract_counts.get('salesorderheader', 0)}, "
                f"order lines touched: {extract_counts.get('salesorderdetail', 0)})."
            ),
            details={"table_counts": extract_counts},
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
    t_docs = dbt_docs_generate()
    t_notify = notify_success_and_kpi(t_el)

    (
        t_check
        >> t_el
        >> t_deps
        >> t_fresh
        >> t_stg
        >> t_int
        >> t_snap
        >> t_marts
        >> t_docs
        >> t_notify
    )
