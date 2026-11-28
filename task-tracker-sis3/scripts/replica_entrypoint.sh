#!/usr/bin/env bash
set -euo pipefail
mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
if [[ ! -s "$PGDATA/PG_VERSION" ]]; then
  runuser -u postgres -- env PGPASSWORD="$PGPASSWORD" pg_basebackup \
    -h postgres -p 5432 -U replicator -D "$PGDATA" -Fp -Xs -P -R
fi
exec docker-entrypoint.sh postgres -c hot_standby=on
