#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
printf 'Primary: \n'
docker compose exec -T postgres psql -U tracker -d tasktracker -c \
 "SELECT application_name, state, sync_state, replay_lag FROM pg_stat_replication;"
printf 'Replica: \n'
docker compose --profile replica exec -T replica psql -U tracker -d tasktracker -c \
 "SELECT pg_is_in_recovery(), now()-pg_last_xact_replay_timestamp() AS last_commit_age;"
