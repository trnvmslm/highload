#!/bin/bash
set -e

PRIMARY_HOST="${PRIMARY_HOST:-postgres-primary}"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_basebackup -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" -R -X stream; do
    sleep 1
  done
  chmod 700 "$PGDATA"
fi

exec postgres -D "$PGDATA" "$@"
