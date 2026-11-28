#!/usr/bin/env bash
# Runs the REST vs gRPC benchmark matrix: fresh server per run, alternating protocol order, N repetitions.
# "protobench.sh grafana" instead drives a REST phase then a gRPC phase against one server for the Grafana row.
set -euo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-3}
DUR=${DUR:-10s}
WARMUP=${WARMUP:-2s}
PROCS=${PROCS:-4}
OUT=${OUT:-loadtest/results/protobench-$(date +%Y%m%d-%H%M).jsonl}
BIN=bin/protobench

mkdir -p "$(dirname "$OUT")" bin
go build -o "$BIN" ./cmd/protobench

if [ "${1:-}" = grafana ]; then
  MIX=${MIX:-90s}
  BURST=${BURST:-60s}
  GOMAXPROCS=$PROCS "$BIN" server >/dev/null 2>&1 &
  srv=$!
  trap 'kill $srv 2>/dev/null' EXIT
  until curl -sf 127.0.0.1:9111/stats >/dev/null 2>&1; do sleep 0.1; done
  for proto in rest grpc; do
    echo "$(date +%T) $proto: fixed-rate mix for $MIX"
    GOMAXPROCS=$PROCS "$BIN" client -proto $proto -op create -rate 5000 -c 128 -d "$MIX" -warmup 0s -metrics :9112 &
    c1=$!
    GOMAXPROCS=$PROCS "$BIN" client -proto $proto -op get -rate 2000 -c 64 -d "$MIX" -warmup 0s -metrics :9113 &
    c2=$!
    GOMAXPROCS=$PROCS "$BIN" client -proto $proto -op batch -batch 100 -rate 20 -c 8 -d "$MIX" -warmup 0s -metrics :9114 &
    c3=$!
    wait $c1 $c2 $c3
    echo "$(date +%T) $proto: closed-loop burst for $BURST"
    GOMAXPROCS=$PROCS "$BIN" client -proto $proto -op create -c 64 -d "$BURST" -warmup 0s -metrics :9112
  done
  echo "$(date +%T) done; open Grafana, row \"API protocols: REST vs gRPC\""
  exit 0
fi

# label | client flags | server flags
SCENARIOS=(
  "create serial (c=1)|-op create -c 1|"
  "create closed c=64|-op create -c 64|"
  "get closed c=64|-op get -c 64|"
  "batch x100 closed c=16|-op batch -batch 100 -c 16|"
  "create open 5k/s|-op create -rate 5000 -c 256|"
  "create open 20k/s|-op create -rate 20000 -c 256|"
  "create closed c=64, store 1ms|-op create -c 64|-store-delay 1ms"
)

run_one() { # label, proto, client flags, server flags, rep
  GOMAXPROCS=$PROCS "$BIN" server $4 >/dev/null 2>&1 &
  local pid=$!
  until curl -sf 127.0.0.1:9111/stats >/dev/null 2>&1; do sleep 0.1; done
  # shellcheck disable=SC2086
  GOMAXPROCS=$PROCS "$BIN" client -proto "$2" $3 -d "$DUR" -warmup "$WARMUP" -label "$1" -rep "$5" -out "$OUT"
  kill "$pid"; wait "$pid" 2>/dev/null || true
}

for rep in $(seq 1 "$REPS"); do
  order="rest grpc"; [ $((rep % 2)) -eq 0 ] && order="grpc rest"
  for s in "${SCENARIOS[@]}"; do
    IFS='|' read -r label cflags sflags <<<"$s"
    for proto in $order; do run_one "$label" "$proto" "$cflags" "$sflags" "$rep"; done
  done
  run_one "create closed c=64, gRPC 4 conns" grpc "-op create -c 64 -conns 4" "" "$rep"
  run_one "create closed c=64, store 1ms, gRPC 4 conns" grpc "-op create -c 64 -conns 4" "-store-delay 1ms" "$rep"
done

echo "raw results: $OUT"
"$BIN" report -in "$OUT"
