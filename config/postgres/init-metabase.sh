#!/usr/bin/env bash
# PostgreSQL roles for Metabase, in this stack's database:
#   metabase_ro  - reads the analytics schema (the dashboard's queries);
#                  read-only, no access to Airflow's tables in public.
#   metabase_app - owns the `metabase` database on this server, where
#                  Metabase keeps its own users, cards and dashboards
#                  (instead of an H2 file). A separate database, not a
#                  schema: Metabase's migrations hard-code schema `public`.
#
# The postgres image runs this once, on a fresh data volume, from
# /docker-entrypoint-initdb.d. It is idempotent, so on an existing volume
# run it by hand:
#   docker compose exec postgres bash /docker-entrypoint-initdb.d/init-metabase.sh
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v owner="$POSTGRES_USER" \
  -v ro_user="${METABASE_DB_USER:-metabase_ro}" \
  -v ro_pass="${METABASE_DB_PASSWORD:-metabase-ro-change-me}" \
  -v app_user="${METABASE_APP_DB_USER:-metabase_app}" \
  -v app_pass="${METABASE_APP_DB_PASSWORD:-metabase-app-change-me}" <<'EOSQL'
-- Both roles: create if missing, then (re)set the password.
SELECT format('CREATE ROLE %I LOGIN', r) FROM unnest(ARRAY[:'ro_user', :'app_user']) AS r
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r)\gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'ro_user', :'ro_pass')\gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'app_user', :'app_pass')\gexec

-- metabase_ro: read-only on analytics. The DAG also runs CREATE SCHEMA IF
-- NOT EXISTS; creating it here lets the default privileges cover every
-- table and view it adds later.
ALTER ROLE :"ro_user" SET default_transaction_read_only = on;
CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION :"owner";
GRANT USAGE ON SCHEMA analytics TO :"ro_user";
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO :"ro_user";
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" IN SCHEMA analytics
  GRANT SELECT ON TABLES TO :"ro_user";

-- metabase_app: owns the database Metabase keeps its own data in.
SELECT format('CREATE DATABASE metabase OWNER %I', :'app_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase')\gexec
EOSQL
echo "metabase roles ready: ${METABASE_DB_USER:-metabase_ro} (read-only), ${METABASE_APP_DB_USER:-metabase_app} (database metabase)"
