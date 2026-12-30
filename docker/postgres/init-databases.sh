#!/bin/bash
set -euo pipefail

# Create isolated logical databases for Iceberg catalog, Dagster metadata, and optional MLflow.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE iceberg_catalog'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'iceberg_catalog')\gexec

    SELECT 'CREATE DATABASE dagster_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagster_meta')\gexec

    SELECT 'CREATE DATABASE mlflow_meta'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mlflow_meta')\gexec
EOSQL
