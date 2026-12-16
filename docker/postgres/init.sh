#!/bin/bash
# Runs once, on the first start of an empty Postgres volume.
#   - database `airflow`      : Airflow metadata
#   - database `transit_dwh`  : the warehouse (staging + star schema)
#   - role `etl_writer`       : used by the Spark job; owns and writes the dwh schemas
#   - role `analyst_ro`       : read-only access to the star schema (dashboards, ad-hoc SQL)
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE DATABASE airflow;
CREATE DATABASE transit_dwh;
CREATE ROLE etl_writer LOGIN PASSWORD '${DWH_ETL_PASSWORD}';
CREATE ROLE analyst_ro LOGIN PASSWORD '${DWH_ANALYST_PASSWORD}';
-- New databases grant CONNECT to PUBLIC by default: lock both down explicitly.
REVOKE ALL ON DATABASE transit_dwh FROM PUBLIC;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
GRANT CONNECT ON DATABASE transit_dwh TO etl_writer, analyst_ro;
GRANT CREATE ON DATABASE transit_dwh TO etl_writer;
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname transit_dwh \
     -f /docker-entrypoint-initdb.d/sql/dwh_schema.sql
