#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
USERS="${USERS:-1000}"
PER_USER="${PER_USER:-200}"
docker compose up -d postgres
until docker compose exec -T postgres pg_isready -U tracker -d tasktracker >/dev/null 2>&1; do sleep 1; done
# Ensure a repeatable state even when the project was executed before.
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -f /dev/stdin < sql/01_schema.sql
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -v "users=$USERS" -v "per_user=$PER_USER" -U tracker -d tasktracker -f /dev/stdin < sql/02_seed.sql
