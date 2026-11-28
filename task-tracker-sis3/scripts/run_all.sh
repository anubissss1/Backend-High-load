#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
rm -f results/benchmarks.csv results/explain.txt
: "${DURATION:=20}" "${THREADS:=16}" "${RPS:=2000}" "${WARMUP:=5}"
# Recreate data to avoid stale indexes, including a first-time fresh Docker run.
docker compose up -d postgres
until docker compose exec -T postgres pg_isready -U tracker -d tasktracker >/dev/null 2>&1; do sleep 1; done
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -c 'DROP TABLE IF EXISTS tasks_baseline,tasks_indexed,tasks_partitioned,seed_info CASCADE;'
./scripts/setup.sh
mvn -q -DskipTests compile
mvn -q exec:java -Dexec.args="baseline $DURATION $THREADS $RPS $WARMUP"
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -f /dev/stdin < sql/03_indexes.sql
mvn -q exec:java -Dexec.args="indexed $DURATION $THREADS $RPS $WARMUP"
mvn -q exec:java -Dexec.args="partitioned $DURATION $THREADS $RPS $WARMUP"
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -f /dev/stdin < sql/04_explain.sql > results/explain.txt
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -f /dev/stdin < sql/05_diagnostics.sql > results/diagnostics.txt
printf 'Done. Real measured output: results/benchmarks.csv, results/explain.txt, results/diagnostics.txt\n'
