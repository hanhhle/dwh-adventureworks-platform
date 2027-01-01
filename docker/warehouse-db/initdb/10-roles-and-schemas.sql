-- Warehouse bootstrap: one login per job, least privilege.
--
--   loader       EL pipeline (dlt / Airflow) + FastAPI ops logger. Owns raw_aw and ops.
--   transformer  dbt. Reads raw_aw, owns staging, intermediate, and marts.
--   analyst      Metabase / BI. Read-only on marts (granted via default privileges + dbt grants).
--
-- Passwords come from container environment variables on first boot.

\getenv loader_password LOADER_PASSWORD
\getenv transformer_password TRANSFORMER_PASSWORD
\getenv analyst_password ANALYST_PASSWORD

CREATE ROLE loader      LOGIN PASSWORD :'loader_password';
CREATE ROLE transformer LOGIN PASSWORD :'transformer_password';
CREATE ROLE analyst     LOGIN PASSWORD :'analyst_password';

-- Landing zone & operational audit schema (owned by loader)
CREATE SCHEMA raw_aw AUTHORIZATION loader;
CREATE SCHEMA ops    AUTHORIZATION loader;

COMMENT ON SCHEMA raw_aw IS 'Raw incremental copies of the 16 selected AdventureWorks 3NF tables loaded by dlt/Airflow.';
COMMENT ON SCHEMA ops    IS 'Operational audit log tables (pipeline_runs) written by FastAPI / Airflow.';

-- Transform, Snapshot & Presentation layers (owned by transformer / dbt)
CREATE SCHEMA staging      AUTHORIZATION transformer;
CREATE SCHEMA intermediate AUTHORIZATION transformer;
CREATE SCHEMA snapshots    AUTHORIZATION transformer;
CREATE SCHEMA marts        AUTHORIZATION transformer;

COMMENT ON SCHEMA staging      IS 'Cleaned 1:1 staging views built by dbt from raw_aw.';
COMMENT ON SCHEMA intermediate IS 'Enriched & joined intermediate views built by dbt (point-in-time cost, product/geography hierarchies).';
COMMENT ON SCHEMA snapshots    IS 'SCD Type 2 historical snapshots managed by dbt (e.g., snap_products).';
COMMENT ON SCHEMA marts        IS 'Kimball Star Schema & Analytics Marts (2 facts + 8 dims including SCD2 dim_product + 3 analytics marts) exposed read-only to Metabase BI.';

-- Operational audit table for FastAPI + Telegram alerting
CREATE TABLE ops.pipeline_runs (
    run_log_id    BIGSERIAL PRIMARY KEY,
    dag_id        VARCHAR(120) NOT NULL,
    run_id        VARCHAR(200) NOT NULL,
    task_id       VARCHAR(120),
    status        VARCHAR(20)  NOT NULL CHECK (status IN ('STARTED', 'SUCCESS', 'WARNING', 'FAILED', 'KPI_REPORT')),
    rows_loaded   INTEGER      DEFAULT 0,
    duration_sec  NUMERIC(10,2),
    message       TEXT,
    details       JSONB,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
ALTER TABLE ops.pipeline_runs OWNER TO loader;

-- dbt permissions: read raw_aw, create dev/prod schemas
GRANT CONNECT, CREATE ON DATABASE warehouse TO transformer;
GRANT USAGE ON SCHEMA raw_aw TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_aw GRANT SELECT ON TABLES TO transformer;

-- BI (Metabase) permissions: ONLY marts (cannot see raw_aw, staging, intermediate, or ops)
GRANT CONNECT ON DATABASE warehouse TO analyst;
GRANT USAGE ON SCHEMA marts TO analyst;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA marts GRANT SELECT ON TABLES TO analyst;
