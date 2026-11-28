#!/bin/sh
# Clones the primary with pg_basebackup on first start, then runs as a hot standby.
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_isready -h pg-primary -U postgres; do sleep 1; done
  PGPASSWORD=replicator pg_basebackup -h pg-primary -U replicator -D "$PGDATA" -X stream -R -P
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
fi
exec gosu postgres postgres -c hot_standby=on -c shared_buffers=768MB -c effective_cache_size=2GB \
  -c random_page_cost=1.1 -c max_connections=600 -c hot_standby_feedback=on
