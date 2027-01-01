"""DAG: aw_simulate_day — generates 1 new business day of 3NF AdventureWorks orders.

Runs `SELECT * FROM simulator.simulate_day();` against Host 1 (`aw_app` connection)
so the OLTP database continuously produces fresh sales orders for incremental ELT demos.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import DAG, task

from include.notify import on_task_failure, record_pipeline_event


with DAG(
    dag_id="aw_simulate_day",
    description="Generate 1 new business day of simulated orders in AdventureWorks OLTP (3NF).",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Trigger manually during demo or set e.g. '0 6 * * *' before ELT
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": on_task_failure,
    },
    tags=["adventureworks", "simulator", "oltp"],
) as dag:

    @task
    def simulate_one_business_day(**context) -> dict:
        hook = PostgresHook(postgres_conn_id="aw_app")
        row = hook.get_first("SELECT * FROM simulator.simulate_day();")
        if not row:
            raise RuntimeError("simulator.simulate_day() returned no rows.")

        summary = {
            "business_day": str(row[0]),
            "new_orders": int(row[1]),
            "online_orders": int(row[2]),
            "reseller_orders": int(row[3]),
            "new_order_lines": int(row[4]),
            "total_revenue": float(row[5]),
            "price_updates": int(row[6]),
        }

        dag_run = context.get("dag_run")
        record_pipeline_event(
            dag_id="aw_simulate_day",
            run_id=dag_run.run_id if dag_run else "manual",
            task_id="simulate_one_business_day",
            status="SUCCESS",
            rows_loaded=summary["new_order_lines"],
            message=(
                f"Simulated {summary['business_day']}: "
                f"+{summary['new_orders']} orders ({summary['new_order_lines']} lines), "
                f"+${summary['total_revenue']:,.2f} (Total Due incl. Tax & Freight)"
            ),
            details=summary,
        )
        return summary

    simulate_one_business_day()
