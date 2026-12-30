#!/usr/bin/env bash
set -euo pipefail

create_database() {
    local database="$1"
    local username="$2"
    local password="$3"

    psql --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" --set ON_ERROR_STOP=1 <<EOSQL
CREATE USER ${username} WITH PASSWORD '${password}';
CREATE DATABASE ${database} OWNER ${username};
EOSQL
}

create_database airflow airflow airflow
create_database hive hive hive
create_database superset superset superset
create_database datahub datahub datahub

psql --username "${POSTGRES_USER}" --dbname datahub --set ON_ERROR_STOP=1 <<'EOSQL'
CREATE EXTENSION IF NOT EXISTS pg_partman;

DO $$
DECLARE
    extension_schema text;
BEGIN
    SELECT namespace.nspname
    INTO extension_schema
    FROM pg_extension AS extension
    JOIN pg_namespace AS namespace ON namespace.oid = extension.extnamespace
    WHERE extension.extname = 'pg_partman';

    EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO datahub', extension_schema);
    EXECUTE format('GRANT ALL ON ALL TABLES IN SCHEMA %I TO datahub', extension_schema);
    EXECUTE format('GRANT ALL ON ALL SEQUENCES IN SCHEMA %I TO datahub', extension_schema);
    EXECUTE format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %I TO datahub', extension_schema);
    EXECUTE format('GRANT EXECUTE ON ALL PROCEDURES IN SCHEMA %I TO datahub', extension_schema);
END $$;
EOSQL
