#!/usr/bin/env bash
# SIS #3 database benchmark. Phases run one database at a time (they share the Docker VM's memory):
#   scripts/sis3.sh scylla     ScyllaDB traces and per-operation benchmark (needs scylla-seed once)
#   scripts/sis3.sh postgres   PostgreSQL ladder: steps 0-3 with EXPLAIN, pooling, read replica, retention
#   scripts/sis3.sh grpc       end-to-end gRPC Create/Get through cmd/protobench into PostgreSQL and ScyllaDB
# Every run exports live metrics on :9115 and posts a Grafana annotation.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/compose/db.yml"
OUT=${OUT:-loadtest/results/sis3-${1:-run}.jsonl}
REPS=${REPS:-3}
DUR=${DUR:-10s}
C=${C:-32}
N=${N:-2000000}
PG=postgres://postgres:postgres@localhost:5433
BOUNCER=postgres://postgres:postgres@localhost:6432
REPLICA=postgres://postgres:postgres@localhost:5434
GRAFANA=${GRAFANA:-http://localhost:3000}
BIN=bin/dbbench
PG_CPU=notif-db-pg-primary-1
mkdir -p "$(dirname "$OUT")" bin docs/sis3/plans
go build -o "$BIN" ./cmd/dbbench

say() { echo "$(date +%T) == $*"; }
run() { "$BIN" run -metrics :9115 -linger 6s -annotate "$GRAFANA" -out "$OUT" -d "$DUR" "$@"; }

pg_up() {
  $COMPOSE stop scylla >/dev/null 2>&1 || true
  $COMPOSE up -d --wait pg-primary pg-replica pgbouncer pg-exporter-primary pg-exporter-replica
}

scylla_up() {
  $COMPOSE stop pg-exporter-replica pg-exporter-primary pgbouncer pg-replica pg-primary >/dev/null 2>&1 || true
  $COMPOSE up -d --wait scylla
}

pg_ops() { # level
  for rep in $(seq 1 "$REPS"); do
    for op in create get status inbox unread; do
      run -store postgres -dsn "$PG/nb_step" -level "$1" -op "$op" -c "$C" -label "step$1 $op" -rep "$rep" -containers "$PG_CPU"
    done
  done
}

phase_postgres() {
  pg_up
  if [ "${SEED:-1}" = 1 ]; then say "seeding PostgreSQL with $N notifications"; "$BIN" pg-seed -n "$N"; fi
  for level in 0 1 2 3; do
    say "PostgreSQL step $level: build"
    "$BIN" pg-step -level "$level"
    "$BIN" explain -level "$level" -dsn "$PG/nb_step"
    say "PostgreSQL step $level: benchmark"
    pg_ops "$level"
    if [ "$level" -lt 3 ]; then
      "$BIN" retention -dsn "$PG/nb_step" -level "$level" -label "step$level" -out "$OUT"
    fi
  done

  say "PostgreSQL step 3a: Get before the pruning fix (run-time pruning)"
  for rep in $(seq 1 "$REPS"); do
    run -store postgres -dsn "$PG/nb_step" -level 3 -naive-get -op get -c "$C" -label "step3a get before fix" -rep "$rep" -containers "$PG_CPU"
  done

  say "PostgreSQL step 3 with synchronous_commit=off (durability matched to ScyllaDB's periodic commitlog)"
  for rep in $(seq 1 "$REPS"); do
    for op in create status; do
      run -store postgres -dsn "$PG/nb_step?options=-c%20synchronous_commit%3Doff" -meta-dsn "$PG/nb_step" -level 3 -op "$op" -c "$C" \
        -label "step3 async-commit $op" -rep "$rep" -containers "$PG_CPU"
    done
  done

  say "PostgreSQL step 4: connection pooling (400 clients, direct vs PgBouncer)"
  for rep in $(seq 1 "$REPS"); do
    run -store postgres -dsn "$PG/nb_step" -level 3 -op mixed -c 400 -label "step4 direct 400 conns" -rep "$rep" -containers "$PG_CPU"
    run -store postgres -dsn "$BOUNCER/nb_step" -meta-dsn "$PG/nb_step" -level 3 -op mixed -c 400 -label "step4 pgbouncer 400 clients" -rep "$rep" -containers "$PG_CPU,notif-db-pgbouncer-1"
  done

  say "PostgreSQL step 5: read replica (mixed traffic, reads on primary vs replica)"
  for rep in $(seq 1 "$REPS"); do
    run -store postgres -dsn "$PG/nb_step" -level 3 -op mixed -c 64 -label "step5 reads on primary" -rep "$rep" -containers "$PG_CPU,notif-db-pg-replica-1"
    run -store postgres -dsn "$PG/nb_step" -replica-dsn "$REPLICA/nb_step" -level 3 -op mixed -c 64 -label "step5 reads on replica" -rep "$rep" -containers "$PG_CPU,notif-db-pg-replica-1"
  done

  say "PostgreSQL step 3: retention (DROP partition)"
  "$BIN" retention -dsn "$PG/nb_step" -level 3 -label "step3" -out "$OUT"
}

phase_scylla() {
  scylla_up
  if [ "${SEED:-0}" = 1 ]; then say "seeding ScyllaDB with $N notifications"; "$BIN" scylla-seed -n "$N"; fi
  "$BIN" scylla-trace
  say "ScyllaDB benchmark"
  for rep in $(seq 1 "$REPS"); do
    for op in create get inbox unread; do
      run -store scylla -op "$op" -c "$C" -label "scylla $op" -rep "$rep" -containers notif-db-scylla-1
    done
    run -store scylla -op unread -scan-unread -c "$C" -label "scylla unread scan (before)" -rep "$rep" -containers notif-db-scylla-1
    run -store scylla -op status -lwt=true -c "$C" -label "scylla status lwt (before)" -rep "$rep" -containers notif-db-scylla-1
    run -store scylla -op status -lwt=false -c "$C" -label "scylla status timestamp (after)" -rep "$rep" -containers notif-db-scylla-1
  done
}

phase_grpc() {
  go build -o bin/protobench ./cmd/protobench
  for store in postgres scylla; do
    if [ "$store" = postgres ]; then pg_up; else scylla_up; fi
    for rep in $(seq 1 "$REPS"); do
      for op in create get; do
        say "gRPC end to end: $store $op (rep $rep)"
        bin/protobench server -store "$store" >/dev/null 2>&1 &
        srv=$!
        until curl -sf 127.0.0.1:9111/stats >/dev/null 2>&1; do sleep 0.2; done
        bin/protobench client -proto grpc -op "$op" -c 64 -conns 4 -d "$DUR" -warmup 2s -label "grpc $store $op" -rep "$rep" \
          -out "$OUT" -metrics :9112
        kill "$srv"; wait "$srv" 2>/dev/null || true
      done
    done
  done
}

case "${1:-}" in
  postgres) phase_postgres ;;
  scylla) phase_scylla ;;
  grpc) phase_grpc ;;
  *) echo "usage: $0 postgres|scylla|grpc"; exit 2 ;;
esac
say "done; results in $OUT"
