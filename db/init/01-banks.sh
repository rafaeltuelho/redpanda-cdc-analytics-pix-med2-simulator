#!/usr/bin/env bash
# Runs once on first container start (docker-entrypoint-initdb.d).
# Creates one database per simulated institution and applies the shared schema.
set -euo pipefail

for db in aurora vento cerrado; do
  echo "creating database ${db}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" -c "CREATE DATABASE ${db};"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "${db}" -f /schema/schema.sql
done
