#!/usr/bin/env bash
# SIS #4 measurements on the kind cluster (scripts/kind.sh up first). Each step is one A/B: toggle one env var
# on a deployment, run k6 at a small fixed rate (learning project: 100-200 req/s), save the k6 summary and post a
# Grafana annotation so the screenshot shows where each variant starts.
#   scripts/sis4.sh reset        restart DynamoDB Local, truncate notif_live, recreate topics (12 partitions), seed users
# Compose runs with REDIS_PORT=6382 (state Redis; 6380 is taken by another project) and SCYLLA_MEMORY=1G.
#   scripts/sis4.sh async        ACCEPT_MODE=sync-scylla vs kafka (api fixed at 1 replica)
#   scripts/sis4.sh cache-get    RECENT_CACHE=off vs on, create + GET mix
#   scripts/sis4.sh cache-users  USER_L1=off vs on on the router, then cache flush with CACHE_LEASE=off vs on
#   scripts/sis4.sh consumers    CONSUMER_MODE=batch vs partition with a slow provider (MOCK_LATENCY=400ms)
#   scripts/sis4.sh jitter       RETRY_JITTER=off vs on while the provider fails
#   scripts/sis4.sh shed         LIMITER=off vs on above the knee (RATE, default 600)
#   scripts/sis4.sh chaos        stop cache Redis, then ScyllaDB, under steady load
#   scripts/sis4.sh hpa          step ramp with api fixed at 1 replica, then with the HPA
#   scripts/sis4.sh all          everything above in order
set -euo pipefail
cd "$(dirname "$0")/.."

NS=notifications
GRAFANA=${GRAFANA:-http://localhost:3000}
PROM_RW=${PROM_RW:-http://localhost:9090/api/v1/write}
ADDR=${ADDR:-localhost:50051}
API_URL=${API_URL:-http://localhost:8081}
USERS=${USERS:-10000}
REPS=${REPS:-1}
DUR=${DUR:-45s}
AB_RATE=${AB_RATE:-150}
RATE=${RATE:-600}
OUT=loadtest/results
KAFKA_LOCAL=localhost:9092,localhost:9094,localhost:9096
export REDIS_PORT=${REDIS_PORT:-6382}
REDIS_STATE=notif-redis-1
mkdir -p "$OUT"

say() { echo "$(date +%T) == $*"; }

annotate() {
  curl -s -o /dev/null -X POST "$GRAFANA/api/annotations" -H 'Content-Type: application/json' \
    -d "{\"time\": $(($(date +%s) * 1000)), \"tags\": [\"sis4\"], \"text\": \"$1\"}" || true
}

setenv() { # deployment KEY=VAL...
  local dep=$1; shift
  kubectl -n "$NS" set env "deploy/$dep" "$@" >/dev/null
  kubectl -n "$NS" rollout status "deploy/$dep" --timeout=180s >/dev/null
}

k6run() { # step variant [extra env...]
  local step=$1 variant=$2; shift 2
  for rep in $(seq 1 "$REPS"); do
    say "$step / $variant (rep $rep)"
    annotate "sis4 $step $variant rep $rep"
    env ADDR="$ADDR" USERS="$USERS" TAG="$step-$variant" "$@" \
      K6_PROMETHEUS_RW_SERVER_URL="$PROM_RW" K6_PROMETHEUS_RW_TREND_STATS='p(50),p(95),p(99),max' \
      GOMAXPROCS=2 k6 run -q -o experimental-prometheus-rw \
      --summary-export "$OUT/sis4-$step-$variant-$rep.json" loadtest/k6/grpc-ramp.js
    sleep 10
  done
}

fixed_api() { # pin the api to one replica so A/B steps are not mixed up with autoscaling
  kubectl -n "$NS" delete hpa api --ignore-not-found >/dev/null
  kubectl -n "$NS" scale deploy/api --replicas=1 >/dev/null
  kubectl -n "$NS" rollout status deploy/api --timeout=180s >/dev/null
}

restore_hpa() {
  kubectl kustomize deploy/k8s/overlays/local | kubectl apply -f - >/dev/null
}

reset() {
  say "restart DynamoDB Local (degrades after large runs, see docs/benchmarks.md)"
  docker restart notif-dynamodb-1 >/dev/null
  say "truncate notif_live tables"
  for t in notifications notification_channels_ts inbox inbox_unread; do
    docker exec notif-db-scylla-1 cqlsh -e "TRUNCATE notif_live.$t" 2>/dev/null || true
  done
  say "recreate topics with 12 partitions (Kafka cannot shrink partitions, so delete first)"
  docker exec notif-kafka-1-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 \
    --delete --topic 'notifications\..*' >/dev/null 2>&1 || true
  sleep 5
  docker exec "$REDIS_STATE" redis-cli FLUSHALL >/dev/null
  KAFKA_BROKERS=$KAFKA_LOCAL KAFKA_PARTITIONS_MAX=12 go run ./cmd/migrate
  say "seed $USERS users"
  go run ./cmd/loadgen -url "$API_URL" -users "$USERS" -seed-only
}

step_async() {
  fixed_api
  for mode in sync-scylla kafka; do
    setenv api ACCEPT_MODE=$mode
    for r in 100 200; do k6run async "$mode-$r" RATE=$r DURATION=$DUR; done
  done
}

step_cache_get() {
  fixed_api
  for v in off on; do
    setenv api RECENT_CACHE=$v
    k6run cache-get "$v" RATE="$AB_RATE" DURATION="$DUR" GET_RATIO=0.6
  done
}

step_cache_users() {
  for v in off on; do
    setenv router USER_L1=$v
    k6run cache-users "l1-$v" RATE="$AB_RATE" DURATION="$DUR"
  done
  for v in off on; do
    setenv router CACHE_LEASE=$v
    annotate "sis4 cache flush, lease $v"
    (sleep 15 && docker exec notif-redis-cache-1 redis-cli FLUSHALL >/dev/null) &
    k6run cache-users "lease-$v" RATE="$AB_RATE" DURATION="$DUR"
  done
}

step_consumers() { # slow provider (mockprovider supports a fixed latency only) makes the batch barrier visible
  setenv mockprovider MOCK_LATENCY=400ms
  for v in batch partition; do
    setenv router CONSUMER_MODE=$v
    setenv worker-push CONSUMER_MODE=$v
    k6run consumers "$v" RATE="$AB_RATE" DURATION="$DUR"
  done
  setenv mockprovider MOCK_LATENCY=50ms
}

step_jitter() {
  for v in off on; do
    setenv worker-push RETRY_JITTER=$v
    setenv mockprovider MOCK_ERROR_RATE=1
    annotate "sis4 provider failing, jitter $v"
    k6run jitter "$v" RATE=100 DURATION=20s
    setenv mockprovider MOCK_ERROR_RATE=0
    sleep 60
  done
}

step_shed() {
  fixed_api
  for v in off on; do
    setenv api LIMITER=$v
    k6run shed "$v" RATE="$RATE" DURATION="$DUR" MARKETING_PCT=50
  done
}

step_chaos() {
  restore_hpa
  annotate "sis4 chaos: cache Redis stopped"
  (sleep 15 && docker stop notif-redis-cache-1 >/dev/null && sleep 60 && docker start notif-redis-cache-1 >/dev/null) &
  k6run chaos cache-redis RATE="$AB_RATE" DURATION=120s GET_RATIO=0.3
  wait
  annotate "sis4 chaos: ScyllaDB stopped"
  (sleep 15 && docker stop notif-db-scylla-1 >/dev/null && sleep 60 && docker start notif-db-scylla-1 >/dev/null) &
  k6run chaos scylla RATE="$AB_RATE" DURATION=150s
  wait
}

step_hpa() {
  fixed_api
  k6run hpa fixed-1
  restore_hpa
  kubectl -n "$NS" rollout status deploy/api --timeout=180s >/dev/null
  sleep 90
  k6run hpa autoscaled
}

case "${1:-}" in
  reset) reset ;;
  async) step_async ;;
  cache-get) step_cache_get ;;
  cache-users) step_cache_users ;;
  consumers) step_consumers ;;
  jitter) step_jitter ;;
  shed) step_shed ;;
  chaos) step_chaos ;;
  hpa) step_hpa ;;
  all) reset; step_async; step_cache_get; step_cache_users; step_consumers; step_jitter; step_shed; step_chaos; step_hpa; restore_hpa ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
