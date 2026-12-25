"""Master E2E ELT DAG: AdventureWorks OLTP (3NF) -> raw_aw (dlt) -> Star Schema (dbt) -> Telegram API.

Owner: Giang (DE #2 - Orchestration & dbt) + Lan (Extract) + Hoàng Anh (Alerting)

Pipeline flow:
    check_connections
        >> extract_load_aw_incremental (16 tables via dlt merge on modifieddate)
        >> dbt_deps
        >> dbt_run_staging
        >> dbt_run_intermediate
        >> dbt_run_marts
        >> dbt_test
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
    description="End-to-End ELT: AdventureWorks 3NF -> dlt raw_aw -> dbt Star Schema -> Telegram API.",
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",  # Daily at 07:00
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": on_task_failure,
    },
    tags=["adventureworks", "elt", "dlt", "dbt", "star-schema"],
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
    def dbt_run_staging() -> None:
        _run_dbt(["run", "--select", "path:models/staging"])

    @task
    def dbt_run_intermediate() -> None:
        _run_dbt(["run", "--select", "path:models/intermediate"])

    @task
    def dbt_run_marts() -> None:
        _run_dbt(["run", "--select", "path:models/marts"])

    @task
    def dbt_test() -> None:
        """Data Quality Gate: fails DAG and triggers Telegram Red Alert if any test fails."""
        _run_dbt(["test"])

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
                f"ELT completed cleanly across 16 tables "
                f"(orders touched: {extract_counts.get('salesorderheader', 0)}, "
                f"order lines touched: {extract_counts.get('salesorderdetail', 0)})."
            ),
            details={"table_counts": extract_counts},
        )
        trigger_daily_kpi_report(dag_id="aw_elt_pipeline", run_id=run_id)

    t_check = check_connections()
    t_el = extract_load_aw_incremental()
    t_deps = dbt_deps()
    t_stg = dbt_run_staging()
    t_int = dbt_run_intermediate()
    t_marts = dbt_run_marts()
    t_test = dbt_test()
    t_docs = dbt_docs_generate()
    t_notify = notify_success_and_kpi(t_el)

    t_check >> t_el >> t_deps >> t_stg >> t_int >> t_marts >> t_test >> t_docs >> t_notify
