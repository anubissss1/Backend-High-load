#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# DEV ONLY credentials; run after primary setup. Production requires managed credentials and TLS.
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker <<'SQL'
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='replicator') THEN
  CREATE ROLE replicator REPLICATION LOGIN PASSWORD 'replica_dev_only';
 END IF;
END $$;
SQL
# hba replication is special: host all all does not permit physical replication.
docker compose exec -T -u postgres postgres bash -c '
  grep -q "host replication replicator" "$PGDATA/pg_hba.conf" ||
    echo "host replication replicator 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"
'
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U tracker -d tasktracker -c 'SELECT pg_reload_conf();'
docker compose --profile replica up -d replica
printf 'Replica: localhost:5433 (allow startup). Check with scripts/check_replica.sh\n'
