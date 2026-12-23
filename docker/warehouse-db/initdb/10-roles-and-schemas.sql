-- Warehouse bootstrap: one login per job, least privilege.
--
--   loader       EL pipeline (dlt / Airflow). Owns raw_aw, raw_external, and ops.
--   transformer  dbt. Reads raw_aw & raw_external, creates intermediate & marts.
--   analyst      Metabase / BI. Read-only on marts (granted by dbt post-hook/grants).
--
-- Passwords come from container environment variables on first boot.

\getenv loader_password LOADER_PASSWORD
\getenv transformer_password TRANSFORMER_PASSWORD
\getenv analyst_password ANALYST_PASSWORD

CREATE ROLE loader      LOGIN PASSWORD :'loader_password';
CREATE ROLE transformer LOGIN PASSWORD :'transformer_password';
CREATE ROLE analyst     LOGIN PASSWORD :'analyst_password';

-- Landing zones (untouched extracted copies)
CREATE SCHEMA raw_aw       AUTHORIZATION loader;
CREATE SCHEMA raw_external AUTHORIZATION loader;
CREATE SCHEMA ops          AUTHORIZATION loader;

COMMENT ON SCHEMA raw_aw       IS 'Raw copies of AdventureWorks 3NF tables loaded by dlt/Airflow.';
COMMENT ON SCHEMA raw_external IS 'External datasets (FX rates API, sales targets CSV) loaded by dlt/Airflow.';
COMMENT ON SCHEMA ops          IS 'Data Platform audit logs (pipeline_runs, dq_results, alert_events).';

-- Transform & Presentation layers (owned/managed by dbt)
CREATE SCHEMA intermediate AUTHORIZATION transformer;
CREATE SCHEMA marts        AUTHORIZATION transformer;

COMMENT ON SCHEMA intermediate IS 'Cleaned & joined intermediate models built by dbt.';
COMMENT ON SCHEMA marts        IS 'Star Schema (dim_* & fact_*) exposed to Metabase BI.';

-- dbt permissions
GRANT CONNECT, CREATE ON DATABASE warehouse TO transformer;
GRANT USAGE ON SCHEMA raw_aw, raw_external TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_aw       GRANT SELECT ON TABLES TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw_external GRANT SELECT ON TABLES TO transformer;

-- BI (Metabase) permissions: ONLY marts (cannot see raw_* or ops)
GRANT CONNECT ON DATABASE warehouse TO analyst;
GRANT USAGE ON SCHEMA marts TO analyst;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA marts GRANT SELECT ON TABLES TO analyst;
