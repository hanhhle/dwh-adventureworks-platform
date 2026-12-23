-- Read-only login for the Extract-Load pipeline (Airflow / dlt).
-- Least privilege: el_reader can only SELECT from AdventureWorks OLTP schemas.
--
-- Chạy trên DB đã tồn tại (Host 1 - Hoàng Anh):
--   docker exec -i aw-source-db psql -U postgres -d adventureworks \
--     -v reader_password="change_me_el_reader" -f /opt/initdb/30-el-reader.sql

SELECT CASE
    WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'el_reader')
    THEN format('ALTER ROLE el_reader WITH LOGIN PASSWORD %L', :'reader_password')
    ELSE format('CREATE ROLE el_reader WITH LOGIN PASSWORD %L', :'reader_password')
END \gexec

GRANT CONNECT ON DATABASE adventureworks TO el_reader;

-- AdventureWorks splits 3NF tables across 5 schemas
GRANT USAGE ON SCHEMA sales, production, person, humanresources, purchasing TO el_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sales, production, person, humanresources, purchasing TO el_reader;

-- Ensure future tables created by postgres stay readable
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA sales, production, person, humanresources, purchasing
    GRANT SELECT ON TABLES TO el_reader;
