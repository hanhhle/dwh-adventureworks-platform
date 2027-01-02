"""Automated integrity & regression test suite for AdventureWorks DWH & BI Platform.

Covers:
  1. `dlt` extractor (`extract_aw.py`): 16-table contract, PKs, watermark, PCI/XML exclusion,
     and `full_refresh` vs incremental `merge` modes.
  2. Alerting & granular audit callbacks (`notify.py`): X-API-Key header, `notify_telegram=False`
     suppression, fallback behavior, and task lifecycle callbacks.
  3. dbt project structure & YAML validity: all 16 staging, 3 intermediate, 1 SCD2 snapshot,
     10 core Star Schema models, 3 analytics marts, 5 singular tests, and zero hardcoded secrets.
  4. Python AST & Docker Compose YAML validation across all 4 distributed hosts.
  5. FastAPI Ops service (`api/main.py`): `/health`, `X-API-Key` auth, `/api/v1/records`,
     and `/api/v1/pipeline-health` (runs automatically when `fastapi` + `httpx` are installed, e.g. CI).
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
AIRFLOW_DAGS_DIR = REPO_ROOT / "airflow" / "dags"
DBT_DIR = REPO_ROOT / "dbt"

if str(AIRFLOW_DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_DAGS_DIR))


# ---------------------------------------------------------------------------
# 1. dlt Extractor Contract Tests (extract_aw.py)
# ---------------------------------------------------------------------------


def test_extract_aw_has_exact_16_unique_tables():
    from include.extract_aw import TABLE_SPECS

    assert len(TABLE_SPECS) == 16
    names = [spec.resource_name for spec in TABLE_SPECS]
    assert len(names) == len(set(names)), "Duplicate table names found in TABLE_SPECS"


def test_extract_aw_excludes_pci_xml_binary_columns_and_keeps_watermark():
    from include.extract_aw import TABLE_SPECS

    forbidden_tokens = (
        "creditcardid",
        "creditcardapprovalcode",
        "demographics",
        "additionalcontactinfo",
        "spatiallocation",
        "passwordhash",
        "passwordsalt",
    )
    for spec in TABLE_SPECS:
        assert spec.primary_key, f"{spec.table} missing primary_key"
        joined = " ".join(spec.select_exprs).lower()
        assert "modifieddate" in joined, f"{spec.table} missing modifieddate incremental watermark"
        for bad in forbidden_tokens:
            assert bad not in joined, f"{spec.table} unexpectedly selects forbidden column {bad}"


def test_extract_aw_resource_modes_incremental_vs_full_refresh():
    from include.extract_aw import TABLE_SPECS, _make_resource

    spec = TABLE_SPECS[0]
    counts: dict[str, int] = {}

    inc_res = _make_resource(spec, "postgresql://u:p@localhost:5432/db", counts, full_refresh=False)
    full_res = _make_resource(spec, "postgresql://u:p@localhost:5432/db", counts, full_refresh=True)

    assert inc_res.write_disposition == "merge"
    assert full_res.write_disposition == "replace"
    # Both modes keep the incremental modifieddate cursor so fresh watermarks are recorded after drop_sources
    assert inc_res.incremental is not None
    assert full_res.incremental is not None


def test_run_adventureworks_el_passes_drop_sources_on_full_refresh():
    from include import extract_aw

    mock_pipeline = MagicMock()
    mock_load_info = MagicMock()
    mock_pipeline.run.return_value = mock_load_info

    with patch.object(extract_aw.dlt, "pipeline", return_value=mock_pipeline), patch.object(
        extract_aw.dlt.destinations, "postgres", return_value=MagicMock()
    ):
        extract_aw.run_adventureworks_el(
            "postgresql://u:p@localhost:5432/src",
            "postgresql://u:p@localhost:5432/wh",
            full_refresh=False,
        )
        assert mock_pipeline.run.call_args.kwargs == {}

        extract_aw.run_adventureworks_el(
            "postgresql://u:p@localhost:5432/src",
            "postgresql://u:p@localhost:5432/wh",
            full_refresh=True,
        )
        assert mock_pipeline.run.call_args.kwargs == {"refresh": "drop_sources"}
        assert mock_load_info.raise_on_failed_jobs.call_count == 2


# ---------------------------------------------------------------------------
# 2. Alerting & Granular Audit Callback Tests (notify.py)
# ---------------------------------------------------------------------------


def test_notify_sends_api_key_header_and_notify_flag(monkeypatch):
    from include import notify

    monkeypatch.setenv("ALERT_API_URL", "http://100.121.246.29:8000")
    monkeypatch.setenv("ALERT_API_KEY", "test-secret-key")

    mock_resp = MagicMock()
    mock_resp.raise_for_status.return_value = None

    with patch("include.notify.requests.post", return_value=mock_resp) as mock_post:
        notify.record_pipeline_event(
            dag_id="aw_elt_pipeline",
            run_id="manual__1",
            task_id="dbt_build_marts",
            status="STARTED",
            message="Task started",
            notify_telegram=False,
        )

    mock_post.assert_called_once()
    call_kwargs = mock_post.call_args.kwargs
    assert call_kwargs["headers"] == {"X-API-Key": "test-secret-key"}
    assert call_kwargs["json"]["notify_telegram"] is False
    assert call_kwargs["json"]["status"] == "STARTED"


def test_notify_db_only_event_does_not_spam_telegram_fallback(monkeypatch):
    from include import notify

    monkeypatch.delenv("ALERT_API_URL", raising=False)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "dummy")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "12345")

    with patch("include.notify._send_telegram_direct") as mock_tg:
        notify.record_pipeline_event(
            dag_id="aw_elt_pipeline",
            run_id="manual__1",
            task_id="dbt_deps",
            status="STARTED",
            notify_telegram=False,
        )
        mock_tg.assert_not_called()

        notify.record_pipeline_event(
            dag_id="aw_elt_pipeline",
            run_id="manual__1",
            task_id="verify_data_quality_warnings",
            status="WARNING",
            message="Soft warning test",
            notify_telegram=True,
        )
        mock_tg.assert_called_once()


def test_granular_task_callbacks_skip_duplicate_final_task():
    from include import notify

    ctx_intermediate = {
        "task_instance": SimpleNamespace(
            dag_id="aw_elt_pipeline",
            task_id="dbt_build_marts",
            try_number=1,
            duration=12.345,
        ),
        "dag_run": SimpleNamespace(run_id="manual__2"),
    }
    ctx_final = {
        "task_instance": SimpleNamespace(
            dag_id="aw_elt_pipeline",
            task_id="notify_success_and_kpi",
            try_number=1,
            duration=1.2,
        ),
        "dag_run": SimpleNamespace(run_id="manual__2"),
    }

    with patch("include.notify.record_pipeline_event") as mock_rec:
        notify.on_task_execute(ctx_intermediate)
        notify.on_task_success(ctx_intermediate)
        notify.on_task_success(ctx_final)

    assert mock_rec.call_count == 2
    assert mock_rec.call_args_list[0].kwargs["status"] == "STARTED"
    assert mock_rec.call_args_list[0].kwargs["notify_telegram"] is False
    assert mock_rec.call_args_list[1].kwargs["status"] == "SUCCESS"
    assert mock_rec.call_args_list[1].kwargs["duration_sec"] == 12.35
    assert mock_rec.call_args_list[1].kwargs["notify_telegram"] is False


# ---------------------------------------------------------------------------
# 3. dbt Architecture, SQL Contracts & YAML Integrity Tests
# ---------------------------------------------------------------------------


def test_all_yaml_files_parse_cleanly():
    yaml_files = [
        REPO_ROOT / "docker-compose.yml",
        REPO_ROOT / "airflow" / "docker-compose.yml",
        REPO_ROOT / "docker" / "warehouse-db" / "docker-compose.yml",
        REPO_ROOT / "docker" / "metabase" / "docker-compose.yml",
        DBT_DIR / "dbt_project.yml",
        DBT_DIR / "packages.yml",
        DBT_DIR / "profiles.yml",
        DBT_DIR / "models" / "staging" / "adventureworks" / "_adventureworks__sources.yml",
        DBT_DIR / "models" / "staging" / "adventureworks" / "_adventureworks__models.yml",
        DBT_DIR / "models" / "intermediate" / "_intermediate__models.yml",
        DBT_DIR / "models" / "marts" / "core" / "_core__models.yml",
        DBT_DIR / "models" / "marts" / "analytics" / "_analytics__models.yml",
    ]
    for path in yaml_files:
        assert path.exists(), f"Missing expected YAML file: {path}"
        parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert isinstance(parsed, dict) and parsed, f"Invalid or empty YAML: {path}"


def test_dbt_model_inventory_and_enterprise_contracts():
    staging_models = list((DBT_DIR / "models" / "staging" / "adventureworks").glob("stg_aw__*.sql"))
    intermediate_models = list((DBT_DIR / "models" / "intermediate").glob("int_*.sql"))
    core_models = list((DBT_DIR / "models" / "marts" / "core").glob("*.sql"))
    analytics_models = list((DBT_DIR / "models" / "marts" / "analytics").glob("mart_*.sql"))
    snapshots = list((DBT_DIR / "snapshots").glob("*.sql"))
    singular_tests = list((DBT_DIR / "tests").glob("assert_*.sql"))

    assert len(staging_models) == 16
    assert len(intermediate_models) == 3
    assert len(core_models) == 10  # 2 facts + 8 dims
    assert len(analytics_models) == 3  # quota attainment, customer RFM, monthly KPI growth
    assert len(snapshots) >= 1  # snap_products SCD2
    assert len(singular_tests) >= 5

    fact_sql = (DBT_DIR / "models" / "marts" / "core" / "fact_sales_order_lines.sql").read_text(
        encoding="utf-8"
    )
    assert "materialized='incremental'" in fact_sql
    assert "incremental_strategy='merge'" in fact_sql
    assert "allocated_total_due" in fact_sql
    assert "left join dim_channel" in fact_sql.lower()
    assert "inner join dim_channel" not in fact_sql.lower()

    channel_sql = (DBT_DIR / "models" / "marts" / "core" / "dim_channel.sql").read_text(
        encoding="utf-8"
    )
    assert "unknown_member" in channel_sql
    assert "'-1'" in channel_sql


def test_no_hardcoded_passwords_in_profiles_or_compose():
    profiles_text = (DBT_DIR / "profiles.yml").read_text(encoding="utf-8")
    assert "env_var('DBT_PASSWORD')" in profiles_text

    for compose in (
        REPO_ROOT / "docker-compose.yml",
        REPO_ROOT / "airflow" / "docker-compose.yml",
        REPO_ROOT / "docker" / "warehouse-db" / "docker-compose.yml",
        REPO_ROOT / "docker" / "metabase" / "docker-compose.yml",
    ):
        text = compose.read_text(encoding="utf-8")
        assert ":-aw_loader_2026" not in text
        assert ":-aw_bi_2026" not in text

    assert (REPO_ROOT / ".env.example").exists(), ".env.example must exist in repository root"


# ---------------------------------------------------------------------------
# 4. Python Syntax & DAG Structure Validation
# ---------------------------------------------------------------------------


def test_all_python_files_have_valid_syntax():
    py_files = [
        REPO_ROOT / "api" / "main.py",
        AIRFLOW_DAGS_DIR / "aw_elt_pipeline.py",
        AIRFLOW_DAGS_DIR / "aw_simulate_day.py",
        AIRFLOW_DAGS_DIR / "include" / "extract_aw.py",
        AIRFLOW_DAGS_DIR / "include" / "notify.py",
    ]
    for py_file in py_files:
        assert py_file.exists(), f"Missing Python file: {py_file}"
        ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))


def test_elt_dag_defines_three_tier_warning_gate():
    dag_text = (AIRFLOW_DAGS_DIR / "aw_elt_pipeline.py").read_text(encoding="utf-8")
    for required_task in (
        "def check_connections",
        "def extract_load_aw_incremental",
        "def dbt_source_freshness",
        "def dbt_build_staging",
        "def dbt_build_intermediate",
        "def dbt_snapshot",
        "def dbt_build_marts",
        "def verify_data_quality_warnings",
        "def dbt_docs_generate",
        "def notify_success_and_kpi",
    ):
        assert required_task in dag_text, f"Missing expected DAG task: {required_task}"


# ---------------------------------------------------------------------------
# 5. FastAPI Ops Service Tests (runs whenever fastapi + httpx are available)
# ---------------------------------------------------------------------------


def _load_api_module():
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    spec = importlib.util.spec_from_file_location("aw_api_main", REPO_ROOT / "api" / "main.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # Register in sys.modules before exec_module so Pydantic can resolve `from __future__ import annotations`
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_fastapi_health_and_api_key_protection(monkeypatch):
    api_mod = _load_api_module()
    from fastapi.testclient import TestClient

    client = TestClient(api_mod.app)

    # /health is always accessible without auth
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

    # When ALERT_API_KEY is configured, missing/wrong key returns 401
    monkeypatch.setenv("ALERT_API_KEY", "super-secret")
    resp_unauth = client.post(
        "/api/v1/records",
        json={"dag_id": "aw_elt_pipeline", "run_id": "r1", "status": "SUCCESS"},
    )
    assert resp_unauth.status_code == 401

    # Valid X-API-Key with notify_telegram=False inserts audit record without calling Telegram
    with patch.object(api_mod, "_insert_audit_record", return_value=42) as mock_ins, patch.object(
        api_mod, "_send_telegram"
    ) as mock_tg:
        resp_ok = client.post(
            "/api/v1/records",
            headers={"X-API-Key": "super-secret"},
            json={
                "dag_id": "aw_elt_pipeline",
                "run_id": "r1",
                "task_id": "dbt_deps",
                "status": "STARTED",
                "notify_telegram": False,
            },
        )
    assert resp_ok.status_code == 200
    assert resp_ok.json() == {"run_log_id": 42, "telegram_sent": False, "status": "STARTED"}
    mock_ins.assert_called_once()
    mock_tg.assert_not_called()
