# Plan: SIS #4 — Scale-out and resilience

## Summary
Turn the accept path into **Kafka-first write-behind** (API produces to Kafka and returns 202; a new `persister` writes notification rows to ScyllaDB in batches), move status/inbox/unread to ScyllaDB, add a **two-tier user cache with distributed leases**, a **write-through notification cache with rank-guarded in-place updates**, **per-partition Kafka pipelines**, **adaptive priority-aware load shedding**, breakers/timeouts/jittered retries, then deploy the apps to **kind with HPA (CPU) + KEDA (lag)**, run a **k6 gRPC step ramp**, and write a USE/RED + pprof **bottleneck analysis** in `SIS4_report.md` with Grafana screenshots.

## User Story
As the student defending SIS #4, I want each rubric item (caching, Kafka async processing, resilience patterns, Kubernetes + HPA, load test, bottleneck analysis) implemented as one measured step with before/after numbers, a Grafana panel and a screenshot, so that every claim in the report is backed by evidence and an explanation of the choice.

## Problem → Solution
API writes synchronously to DynamoDB Local (one instance saturates at ~2–3.4K req/s, `docs/benchmarks.md`), K8s manifests have never met a cluster and the local overlay deletes every autoscaler, bulkhead isolation and retry storms are unmeasured, Redis is one fail-closed instance for both cache and state → Kafka-first accept, ScyllaDB hot store, two Redis roles, measured caches, overload control, real HPA/KEDA scaling on kind, k6 capacity curve and a written bottleneck analysis.

## Metadata
- **Complexity**: XL (one SIS deliverable; executed as phases A–H with a runnable checkpoint after each)
- **Source PRD**: N/A (task sheet image: SIS #4, 5 points)
- **PRD Phase**: N/A
- **Estimated Files**: ~45 (≈20 new, ≈25 updated)

---

## Decisions (asked and answered 2026-12-05) — each must be explained in the report

| # | Area | Decision | Why (to write in report) | Real-world reference |
|---|---|---|---|---|
| D1 | Accept path | **Kafka-first, write-behind.** API → `notifications.requested` (acks=all) → 202. DB is written behind by a consumer | Accept latency becomes Kafka produce time; DB slowness no longer reaches the client; writes get batched | LinkedIn ATC: Kafka is the notification gateway's input ([LinkedIn](https://engineering.linkedin.com/blog/2018/03/air-traffic-controller--member-first-notifications-at-linkedin)) |
| D2 | Row store | **ScyllaDB for notification rows, status, inbox, unread.** Postgres leaves the hot path. Users/templates/schedule/campaigns stay on DynamoDB Local (low rate, cached) | Deterministic ids make create a blind write (no LWT), so Scylla wins every hot op (SIS #3: status 3.1×, inbox 10×); TTL+TWCS retention is free; scales by adding nodes | Discord Cassandra→ScyllaDB, 177→72 nodes ([Discord](https://discord.com/blog/how-discord-stores-trillions-of-messages)); Instagram activity/inbox on Cassandra ([DataStax](https://datastax.com/blog/facebooks-instagram-making-switch-cassandra-redis-75-insta-savings)) |
| D3 | Idempotency | **Deterministic id** = UUIDv5(namespace, producer+":"+key) when a key is sent, UUIDv7 otherwise. A retry rewrites the row (last attempt's `created_at`/data win — document this, the rows are *not* byte-identical); duplicate sends stopped by existing worker dedupe (24 h) | No lookup on the hot path | Kafka idempotent producer; Stripe-style keys (reasoned, not verified) |
| D3b | Status ordering | **Constant rank-timestamp base**: status writes use `USING TIMESTAMP base + rank·1h` with one fixed `base` for every notification (not `created_at`) | LWW only compares writes inside one notification's partition, so a constant base keeps ordering correct; a retry hours later can no longer beat DELIVERED with a lower rank; no need to carry `created_at` in status events | Follow-up to SIS #3 `RankTimestamp` |
| D4 | Fan-out | **Two consumer groups on one topic**: `persister` and `router` both read `notifications.requested` | One write, many readers; slow DB never delays delivery. Cost: status can arrive before row → status writes are upserts (Scylla UPDATE is an upsert) | Kafka log model |
| D5 | Read-your-writes | **Write-through "recent" cache**: API writes the notification into cache Redis at accept (TTL 10 min ± jitter); GET reads cache → Scylla | Covers persister lag; GET is the hot read | Look-aside cache populated by the writer |
| D6 | Cache scope | **Two-tier user cache** (in-process L1 15 s + Redis L2), L1 invalidated over Redis pub/sub | ~35K routing decisions/s at peak; L1 removes Redis round trips and hot-key load | Facebook local caches in front of memcache ([NSDI'13](https://www.usenix.org/conference/nsdi13/scaling-memcache-facebook)) |
| D7 | Invalidation | **Update in place, rank-guarded** (Lua: set channel status only if new rank > cached rank) | Order-independent (commutative); cache stays hot for polling clients | Contrast with Facebook's "delete on write" in the report |
| D7b | Fill race | **Merge-by-rank stubs**: a status update on a missing key creates a stub (status fields only, TTL 30 s); GET treats a key without payload as a miss; the GET fill is a Lua merge keeping the higher rank per channel | Without it: GET miss reads SENT → DELIVERED arrives, finds no key → fill writes SENT, stale for 10 min. With it every write path is commutative, so the cache is never older than the newest event it received | Same idea as Facebook leases (stale-set prevention), done with commutative merges instead |
| D8 | Stampede | **Distributed lease** (Redis `SET lease:… NX PX`) — only the holder loads from DB; others wait briefly and re-read; fill rejected if an invalidation removed the lease | Exactly one DB load per key cluster-wide; also prevents stale sets | Facebook memcache leases; Instagram cached promises ([Instagram](https://instagram-engineering.com/thundering-herds-promises-82191c8af57d)) |
| D9 | Redis layout | **Split**: `redis-cache` (maxmemory 256mb, allkeys-lru, fail-OPEN behind a breaker) and `redis` state (noeviction, existing fail-closed dedupe/limits/caps) | A full cache must never evict dedupe claims; a dead cache costs latency, not availability | Facebook separate memcache pools |
| D10 | Produce | **acks=all, idempotent producer, linger 2 ms**, API waits for the ack before 202 | 202 still means durable (2 of 3 replicas); linger lets franz-go batch concurrent requests | Kafka producer durability settings (LinkedIn/Uber usage: reasoned, not verified) |
| D11 | Partitions | **12 on the laptop** (env cap), production sizing (48/24) kept as code default | Less broker overhead and faster rebalances on 8 CPUs | Confluent partition sizing |
| D12 | Consumers | **Per-partition pipelines** for router and workers (one goroutine per partition, commit contiguous prefix); persister and status keep batch mode | Removes the batch barrier (`docs/benchmarks.md` problem #4); batching is the win for DB writers | franz-go goroutine-per-partition example; Confluent Parallel Consumer, Uber consumer proxy (reasoned, not verified) |
| D13 | Batching | **Flush at 500 records OR 50 ms**, commit offsets after the DB write | At-least-once; idempotent writes make redelivery harmless | — |
| D14 | Resilience | **Priority-aware load shedding, equal jitter on retry tiers (delay in [tier/2, tier), user-confirmed over full jitter to keep tier meaning), breakers + fallbacks on Scylla/cache/producer, explicit timeouts + deadline propagation** | Each one is measured or shown by chaos | Google SRE ch. 21 criticality ([SRE book](https://sre.google/sre-book/handling-overload/)); AWS jitter ([Builders' Library](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter)); Hystrix-style fallbacks |
| D15 | Shed signal | **Adaptive concurrency limit (Gradient2-style)** with a reserved share for high priority | No per-machine magic number | Netflix concurrency-limits ([Netflix](https://netflixtechblog.medium.com/performance-under-load-3e6fa9a60581)) |
| D16 | Kafka down | **Producer breaker → fast 503/UNAVAILABLE + Retry-After**; never fake durability | Retries are safe because of D3 | — |
| D17 | Chaos | **Kill cache Redis** (fail-open) and **kill ScyllaDB** (accept unaffected, persister lag grows then drains, zero lost) under load | Proves D9 and the value of D1 | — |
| D18 | Cluster | **kind** (1 control plane + 2 workers, `deploy/k8s/kind-config.yaml`), installed with brew | Matches existing config | — |
| D19 | Deps | **Kafka, Scylla, Redis×2, DynamoDB Local, Prometheus/Grafana stay in compose**; apps run in kind and reach them via `host.docker.internal` | Saves memory, keeps the 3-broker cluster, keeps one Grafana | Managed MSK/ElastiCache outside the cluster |
| D20 | Autoscaling | **API: HPA on CPU. Consumers (router, persister, status, workers): KEDA on lag** (KEDA creates HPA objects) | Scale on what limits each tier | — |
| D21 | Load tool | **k6 with gRPC**, open-loop `ramping-arrival-rate`, runs on host, metrics via Prometheus remote write | Industry tool; open-loop avoids coordinated omission | — |
| D22 | Profile | **Step ramp to find the knee**, run twice: API fixed at 1 replica vs HPA enabled | Capacity curve + scale-out gain | — |
| D23 | Analysis | **Find and explain, no fix**: USE per resource + RED per service + pprof of the saturated component; ranked bottleneck list with proposed fixes | Rubric: "submit a bottleneck analysis" | Brendan Gregg USE method |
| D24 | Report | **`SIS4_report.md` in the repo root** next to README, screenshots in `images/sis4/`, README gets a short link | — | — |

Delivery verification: k6 cannot check delivery, so "zero lost" is proven by **counter reconciliation** in Prometheus: `api accepted` = `persister_written_total` (after drain) = router `processed_total` (after drain).

---

## UX Design

### Before
```
client ──gRPC──► api ──TransactWriteItems──► DynamoDB Local ──Streams──► relay ──► Kafka ──► router ──► workers
           202 only after the DB write (p95 114 ms at 2K/s, saturates ~3.4K/s)
GET ──► api ──► DynamoDB Local
```

### After
```
client ──gRPC──► api [limiter → producer breaker] ──acks=all──► Kafka notifications.requested ──► 202 (ms)
                   └─ async pipelined HSET ──► redis-cache (recent notification hash, TTL 10m)
Kafka requested ──► persister (group "persister", 500/50ms) ──► ScyllaDB notifications
               └──► router (group "router", per-partition) ─users L1→L2(lease)→DynamoDB─► dispatch lanes ──► workers
workers/router ──► notifications.status ──► status svc ──► ScyllaDB channels_ts + Lua rank-guarded update in redis-cache
GET ──► api ──► redis-cache (hit) │ miss ──► ScyllaDB (notification + channels) ──► fill
kind: api (HPA CPU) · router/persister/status/workers (KEDA lag) · Prometheus agent ──remote write──► compose Prometheus
```

### Interaction Changes
| Touchpoint | Before | After | Notes |
|---|---|---|---|
| Create response | `duplicate` true on replay | `duplicate` always false; same id on replay | Contract change (D3); document in report and proto comment |
| Create when Kafka down | n/a (DynamoDB) | `UNAVAILABLE` / HTTP 503 + `Retry-After` | D16 |
| Create when overloaded | queues until timeouts | `RESOURCE_EXHAUSTED` / 429, marketing shed first | D14/D15 |
| GET right after POST | always found | found via recent cache | D5 |
| gRPC port in K8s | not exposed | Service port 50051, NodePort 30051 → host 50051 | needed by k6 |

---

## Mandatory Reading

| Priority | File | Lines | Why |
|---|---|---|---|
| P0 | `internal/ingest/ingest.go` | 38-41, 78-94, 122-135, 137-192 | Store interface, Accept, Get, Build — Accept/Get are rewritten |
| P0 | `cmd/api/main.go` | 25-115 | Wiring pattern for every `cmd/*` (`config.Load`, `app.Run`, `rt.Ctx`) |
| P0 | `internal/kafkax/batch.go` | 1-77 | `RunBatches` (kept for persister/status), `ProcessBatches` (replaced for router/workers) |
| P0 | `internal/kafkax/topics.go` | 17-80 | Topic names, `RetryTiers`, `AllTopics` sizing (partition cap goes here) |
| P0 | `internal/relay/relay.go` | 198-236 | `toKafka` / `requestedEvent` — move into `kafkax` and reuse in API |
| P0 | `internal/store/scylla/scylla.go` | 14-135 | Session, Create (LWT, replaced by blind write), Get, `RankTimestamp`, `ApplyStatus` |
| P0 | `deploy/db/scylla/schema.cql` | all | Tables reused: notifications, notification_channels_ts, inbox, inbox_unread |
| P0 | `internal/users/service.go` | all | Existing read-through cache; becomes two-tier with leases |
| P0 | `internal/status/consumer.go` | all | Coalesce + apply; gets Scylla + cache writer |
| P1 | `internal/worker/consumer.go` | 18, 30-33, 72-98, 100-120 | Retry stamping (`dueHeader`, line 81) for jitter; consumer entry |
| P1 | `internal/router/consumer.go` | 36-46 | Router consumer entry |
| P1 | `internal/worker/worker.go` | 54, 63-75, 134, 164-166 | gobreaker pattern to mirror |
| P1 | `internal/transport/grpcapi/server.go` | 22-80 | Interceptors, `toStatus` error mapping |
| P1 | `internal/transport/rest/handlers.go`, `middleware.go`, `handlers_users.go:158-161` | — | REST mapping, Inbox interface |
| P1 | `internal/channels/inapp.go` | 14-20 | Inbox Put interface |
| P1 | `cmd/status/main.go` 55-90; `cmd/router/main.go` 25-73; `cmd/worker/main.go` 40, 98, 120 | — | Service wiring |
| P1 | `deploy/k8s/overlays/local/kustomization.yaml`, `deploy/k8s/base/{api,hpa,keda,configmap}.yaml`, `deploy/k8s/manifests_test.go` | all | Overlay currently deletes autoscalers |
| P1 | `deploy/compose/docker-compose.yml` 1-60, 84-120; `deploy/compose/db.yml` 87-98 | — | Kafka listeners, Redis, Scylla flags |
| P2 | `internal/observability/observability.go` | 47-60 | Admin mux (add pprof) |
| P2 | `deploy/grafana/dashboards/notification-platform.json` | — | Row/panel JSON style (SIS #3 row is the template) |
| P2 | `README.md` | 1-60 | SIS #3 report structure to mirror in `SIS4_report.md` |
| P2 | `scripts/sis3.sh` | 1-60 | Orchestration + Grafana annotation pattern for `scripts/sis4.sh` |
| P2 | `loadtest/k6/notify.js` | all | Existing k6 style (REST) |

## External Documentation

| Topic | Source | Key Takeaway |
|---|---|---|
| franz-go | pkg.go.dev `github.com/twmb/franz-go/pkg/kgo` (`ProducerLinger`, `AutoCommitMarks`, `MarkCommitRecords`, `PauseFetchTopics`, `OnPartitionsAssigned/Revoked/Lost`) | Idempotent producer is on by default with acks=all; mark-based commits suit per-partition pipelines |
| franz-go goroutine-per-partition | franz-go repo `examples/goroutine_per_partition_consuming` | Reference implementation for D12 |
| gocql | `gocql.ClusterConfig` (`DisableInitialHostLookup`, `Timeout`) | Needed to reach compose Scylla from kind pods |
| Scylla batches | ScyllaDB docs "BATCH" | Multi-partition batches are an anti-pattern; use concurrent token-aware single-row writes |
| gRPC keepalive | `google.golang.org/grpc/keepalive.ServerParameters{MaxConnectionAge, MaxConnectionAgeGrace}` | Forces clients to reconnect so new HPA pods get traffic |
| k6 gRPC | k6 docs `k6/net/grpc`, executor `ramping-arrival-rate`, output `experimental-prometheus-rw` | Open-loop; `K6_PROMETHEUS_RW_TREND_STATS=p(50),p(95),p(99)` |
| KEDA | keda.sh "Apache Kafka scaler", install via release YAML (no helm) | `lagThreshold`, `activationLagThreshold`; maxReplicas ≤ partitions |
| metrics-server on kind | metrics-server `components.yaml` | Needs `--kubelet-insecure-tls` on kind |
| Prometheus remote write | receiver `--web.enable-remote-write-receiver`; in-cluster `--enable-feature=agent` | One Grafana for compose and kind metrics |
| Netflix Gradient2 | github.com/Netflix/concurrency-limits `Gradient2Limit` | limit = limit × (longRtt/shortRtt) + queueSize, smoothed |

---

## Patterns to Mirror

### NAMING_CONVENTION / SERVICE WIRING
```go
// SOURCE: cmd/api/main.go:25-35,38-46,60
type cfg struct {
	config.Base
	config.Dynamo
	config.Redis
	ListenAddr  string  `env:"API_ADDR" envDefault:":8081"`
	GRPCAddr    string  `env:"GRPC_ADDR" envDefault:":50051"`
}
// main runs the public REST and gRPC APIs.
func main() {
	c, err := config.Load[cfg]()
	...
	c.ServiceName = "api"
	if c.AdminAddr == "" { c.AdminAddr = ":9101" }
	app.Run(c.Base, ready, func(rt app.Runtime) error { ... })
}
```
New config structs go in `internal/config/config.go` next to `Redis` (`CacheRedis{Addr env:"CACHE_REDIS_ADDR"}`, `Scylla{Hosts []string env:"SCYLLA_HOSTS" envSeparator:","}`).

### ERROR_HANDLING
```go
// SOURCE: internal/ingest/ingest.go:25-29
var (
	ErrNotFound = errors.New("notification not found")
	ErrPersist  = errors.New("failed to persist notification")
	ErrLoad     = errors.New("failed to load notification")
)
// SOURCE: internal/transport/grpcapi/server.go:69-80
func toStatus(err error) error {
	var ve *ingest.ValidationError
	switch {
	case errors.As(err, &ve):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ingest.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
```
Add `ErrUnavailable` (→ `codes.Unavailable`, REST 503 + `Retry-After: 1`) and `ErrOverloaded` (→ `codes.ResourceExhausted`, REST 429).

### LOGGING_PATTERN
```go
// SOURCE: internal/status/consumer.go:69,100
c.Log.Error("undecodable status event", "offset", r.Offset, "err", err)
c.Log.Warn("status update failed, retrying", "notification_id", e.NotificationId, "err", err)
```

### METRICS_PATTERN
```go
// SOURCE: internal/status/consumer.go:19-22
received = promauto.NewCounter(prometheus.CounterOpts{Name: "status_events_total", Help: "Status events consumed."})
// SOURCE: internal/transport/grpcapi/server.go:25
Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
```

### CIRCUIT BREAKER PATTERN
```go
// SOURCE: internal/worker/worker.go:63-75,134,164-166
func NewBreaker(name string) *gobreaker.CircuitBreaker[channels.Result] {
	return gobreaker.NewCircuitBreaker[channels.Result](gobreaker.Settings{ ... ReadyToTrip: func(c gobreaker.Counts) bool { ... } })
}
result, err := w.Breaker.Execute(func() (channels.Result, error) { return w.Sender.Send(sendCtx, msg) })
case errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests):
```

### CACHE PATTERN (to extend)
```go
// SOURCE: internal/users/service.go:39-66
if raw, err := s.rdb.Get(ctx, key).Bytes(); err == nil { ...gob decode...; return d, nil }
v, err, _ := s.sf.Do(userID, func() (any, error) {
	d, err := s.store.Load(ctx, userID)
	...
	if !d.Found { return d, nil }          // unknown users never cached (ADR-008)
	_ = s.rdb.Set(ctx, key, buf.Bytes(), s.ttl).Err()
	return d, nil
})
```

### KAFKA RECORD PATTERN
```go
// SOURCE: internal/relay/relay.go:212-236
rec := &kgo.Record{Topic: topic, Key: []byte(n.UserID), Value: val,
	Headers: []kgo.RecordHeader{{Key: "notification_id", Value: []byte(n.ID)}}}
if n.TraceParent != "" { rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(n.TraceParent)}) }
func requestedEvent(n *domain.Notification) *events.NotificationRequested { ... CreatedAt: n.CreatedAt }
```

### CONSUMER CLIENT PATTERN
```go
// SOURCE: cmd/status/main.go:55-62
kc, err := kafkax.NewClient(c.Brokers,
	kgo.ConsumerGroup("status"),
	kgo.ConsumeTopics(kafkax.TopicStatus),
	kgo.DisableAutoCommit(),
	kgo.BlockRebalanceOnPoll(),
	kgo.FetchMaxWait(250*time.Millisecond),
)
defer kafkax.Close(kc, 10*time.Second)
```

### SCYLLA WRITE PATTERN
```go
// SOURCE: internal/store/scylla/scylla.go:109-111,120-124
func RankTimestamp(rank int, created time.Time) int64 {
	return created.UnixMicro() + int64(rank)*int64(time.Hour/time.Microsecond)
}
return s.S.Query(`UPDATE notification_channels_ts USING TIMESTAMP ? SET status = ?, rank = ?, detail = ? WHERE notification_id = ? AND channel = ?`,
	RankTimestamp(rank, IDTime(id)), status, rank, detail, id, channel).WithContext(ctx).Exec()
```

### RETRY STAMPING (jitter goes here)
```go
// SOURCE: internal/worker/consumer.go:77-82
out = append(out, &kgo.Record{
	Topic:   kafkax.RetryTopic(ch, r.Delay),
	Key:     []byte(r.Msg.UserId),
	Value:   val,
	Headers: []kgo.RecordHeader{{Key: dueHeader, Value: []byte(strconv.FormatInt(c.Worker.Now().Add(r.Delay).UnixMilli(), 10))}},
})
```

### TEST_STRUCTURE
```go
// SOURCE: internal/users/service_test.go:15-35
type countingStore struct { Store; data domain.UserData; loads int }
func testRedis(t *testing.T) *redis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" { t.Skip("REDIS_ADDR not set") }
	...
}
// SOURCE: internal/store/scylla/scylla_test.go:17-24
hosts := os.Getenv("SIS3_SCYLLA_HOSTS")
if hosts == "" { t.Skip("SIS3_SCYLLA_HOSTS not set") }
```
testify `require`; fakes for unit tests (run under `-short`); live tests gated by env vars.

### PROJECT RULES (CLAUDE.md)
One-line comment per function saying what it does, nothing else. No Claude contributor / co-author lines in commits (overrides default attribution). Explain every choice. Offer improvement advice.

---

## Files to Change

| File | Action | Justification |
|---|---|---|
| `deploy/compose/docker-compose.yml` | UPDATE | `redis-cache`; Kafka `DOCKER` listener advertised `host.docker.internal:2909{2,4,6}`; Prometheus remote-write receiver |
| `deploy/compose/db.yml` | UPDATE | Scylla `--memory 1G`, startable with the main stack |
| `deploy/db/scylla/schema.cql` | UPDATE (minor) | Reuse tables; nothing new required beyond SIS #3 tables |
| `internal/store/scylla/scylla.go` | UPDATE | `StatusTimestamp(rank)` constant base (D3b) |
| `cmd/campaign/main.go` (+ adapter in `internal/ingest`) | UPDATE | campaigns emit through the Kafka publisher instead of DynamoDB + relay |
| `cmd/loadgen/main.go` | UPDATE | `-seed-only` flag for k6 runs |
| `scripts/dev.sh` | UPDATE | replace relay with persister |
| `internal/domain/notification.go` | UPDATE | `NotificationID(producer, key)` |
| `internal/config/config.go` | UPDATE | `CacheRedis`, `Scylla` |
| `internal/kafkax/client.go` | UPDATE | linger / delivery timeout opts |
| `internal/kafkax/events.go` | CREATE | `RequestedRecord(n)` moved from relay |
| `internal/kafkax/topics.go` | UPDATE | `KAFKA_PARTITIONS_MAX` cap |
| `internal/kafkax/partitions.go` (+ `_test.go`) | CREATE | `ProcessPartitions` per-partition pipeline |
| `internal/relay/relay.go` | UPDATE | uses `kafkax.RequestedRecord` (kept in repo, no longer deployed) |
| `internal/ingest/ingest.go`, `internal/ingest/publisher.go` (+ tests) | UPDATE/CREATE | Kafka-first Accept, cached Get |
| `internal/cache/recent.go`, `internal/cache/guard.go` (+ tests) | CREATE | recent-notification cache, fail-open guard |
| `internal/users/service.go` (+ test) | UPDATE | L1 + pub/sub + lease |
| `internal/store/scylla/hot.go` (+ test) | CREATE | hot store: rows, status, inbox, unread |
| `internal/persister/persister.go` (+ test), `cmd/persister/main.go` | CREATE | write-behind service |
| `internal/status/consumer.go`, `cmd/status/main.go` | UPDATE | Scylla + cache |
| `internal/router/consumer.go`, `internal/worker/consumer.go`, `internal/worker/worker.go` | UPDATE | partition mode, jitter, `CreatedAt` on status events |
| `internal/overload/limiter.go` (+ test) | CREATE | adaptive limiter |
| `internal/transport/grpcapi/server.go`, `internal/transport/rest/{handlers.go,middleware.go}` (+ tests) | UPDATE | limiter, error mapping, keepalive |
| `internal/observability/observability.go` | UPDATE | pprof on admin mux when `PPROF=1` |
| `cmd/api`, `cmd/router`, `cmd/worker`, `cmd/inapp`, `cmd/migrate` `main.go` | UPDATE | wiring |
| `deploy/k8s/base/persister.yaml` | CREATE | Deployment |
| `deploy/k8s/base/{api.yaml,keda.yaml,configmap.yaml,kustomization.yaml}` | UPDATE | grpc port, persister scaler, env, relay out of base |
| `deploy/k8s/overlays/local/kustomization.yaml` | UPDATE | keep autoscalers, caps, external deps, NodePorts |
| `deploy/k8s/overlays/local/monitoring/*.yaml` | CREATE | metrics-server patch, kube-state-metrics, Prometheus agent |
| `deploy/k8s/kind-config.yaml` | UPDATE | 30051 → 50051 |
| `deploy/k8s/manifests_test.go` | UPDATE | new expectations |
| `deploy/grafana/dashboards/notification-platform.json` | UPDATE | SIS #4 row |
| `loadtest/k6/grpc-ramp.js` | CREATE | step ramp |
| `scripts/kind.sh`, `scripts/sis4.sh` | CREATE | cluster bootstrap; measurement orchestration |
| `Makefile` | UPDATE | `images` + persister; `kind-up`, `kind-down`, `sis4` |
| `SIS4_report.md`, `images/sis4/*.png` | CREATE | report + screenshots |
| `README.md` | UPDATE | SIS #4 summary table + link only |
| `docs/decisions/019..022-*.md`, `docs/decisions/{002,004,008,015,018}.md`, `docs/decisions/README.md`, `docs/kubernetes.md` | CREATE/UPDATE | ADRs and statuses |

## NOT Building
- No Postgres in the request path (D2). No migration of users/templates/schedule/campaigns off DynamoDB Local.
- No fix-and-re-measure cycle for the found bottleneck (D23) — fixes are proposed only.
- No spike, soak or mixed-priority k6 profiles (only the step ramp, D22).
- No Kafka-broker or pod-deletion chaos runs (only D17).
- No production overlay, no Helm charts, no service mesh.
- No key-level parallelism inside partitions; no Redis Cluster; no multi-node Scylla.
- No negative caching, no inbox Redis cache.
- `notification_platform.md` has uncommitted user edits — do not touch it.

---

## Step-by-Step Tasks

### Phase A — Infrastructure (checkpoint: `make up`, both Redis healthy, Kafka reachable from a container via host.docker.internal)

### Task 1: Compose: cache Redis, Kafka listener for kind, remote-write receiver, Scylla memory
- **ACTION**: edit `deploy/compose/docker-compose.yml`, `deploy/compose/db.yml`.
- **IMPLEMENT**:
  - `redis-cache`: `redis:7.4-alpine`, `redis-server --appendonly no --maxmemory 256mb --maxmemory-policy allkeys-lru`, port `6381:6379`, healthcheck like `redis`.
  - `redis` (state): add `--maxmemory-policy noeviction` explicitly.
  - Kafka ×3: the shared anchor `x-kafka-env` (lines 3-18) holds `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` (line 9) and `KAFKA_LISTENERS` (line 10, overridden by kafka-2 line 45 and kafka-3 line 56); advertised listeners are per broker (lines 35, 46, 57). Add `DOCKER:PLAINTEXT` to the map, `DOCKER://:2909N` to each broker's listeners, `DOCKER://host.docker.internal:2909N` to each advertised list; publish `2909N` next to `ports` (lines 31, 41, 52).
  - Prometheus: `--web.enable-remote-write-receiver`.
  - Scylla: `--memory 1G`; make it startable with `make up` (second `-f deploy/compose/db.yml scylla` in `Makefile` target `up-sis4`).
- **MIRROR**: existing blocks in the same files.
- **GOTCHA**: the anchor (lines 1–20) sets listeners; brokers 2/3 override — edit all three. 10 GB VM: stop unrelated `opkit-*`/`premr-*` containers before runs and state it in the report setup.
- **VALIDATE**: `make up`; `docker run --rm edenhill/kcat:1.7.1 -b host.docker.internal:29092 -L` lists 3 brokers advertised on `host.docker.internal`; `redis-cli -p 6381 CONFIG GET maxmemory-policy` → `allkeys-lru`.

### Task 2: Partition cap and Scylla schema apply
- **ACTION**: `internal/kafkax/topics.go`, `cmd/migrate/main.go`.
- **IMPLEMENT**: `AllTopics()` applies `min(spec.Partitions, cap)` with `cap` from `KAFKA_PARTITIONS_MAX` (0 = none), parsed like `loadRetryTiers`; migrate consumes it at `cmd/migrate/main.go:58` (`specs := kafkax.AllTopics()`). Migrate also applies `deploy/db/scylla/schema.cql` when `SCYLLA_HOSTS` is set (split on `;`, skip empty). Log a warning per topic whose existing partition count differs (Kafka can't shrink); `scripts/sis4.sh reset` deletes and recreates topics.
- **MIRROR**: `loadRetryTiers` (topics.go:25-41).
- **VALIDATE**: `KAFKA_PARTITIONS_MAX=12 make migrate` → kafka-ui shows 12 partitions.

### Task 3: Constant rank-timestamp base (D3b)
- **ACTION**: `internal/store/scylla/scylla.go:109-111` (add a sibling, keep SIS #3's function for `dbbench`).
- **IMPLEMENT**: `var rankBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)`; `func StatusTimestamp(rank int) int64 { return rankBase.UnixMicro() + int64(rank)*int64(time.Hour/time.Microsecond) }`. All SIS #4 status writes (`Hot.ApplyStatus`, Task 7) use it. No proto change; status events need no `created_at`. Status events are built at `internal/router/router.go:60`, `internal/worker/worker.go:86`, `internal/status/webhook.go:73` — none change.
- **GOTCHA**: Only status writes may touch `notification_channels_ts`; a write without `USING TIMESTAMP` (server "now") would always win. The base must be in the past (Scylla rejects far-future timestamps via `restrict_future_timestamp`). TTL is unaffected (counted from write time).
- **VALIDATE**: unit test: `StatusTimestamp(rankDelivered) > StatusTimestamp(rankQueued)`; live test in Task 7: QUEUED written after DELIVERED (simulating a retry hours later) leaves DELIVERED.

### Phase B — Kafka-first accept path (checkpoint: POST 202 in ms; row in Scylla; GET works immediately)

### Task 4: Deterministic id
- **ACTION**: `internal/domain/notification.go`.
- **IMPLEMENT**: fixed `idNamespace` UUID; `NotificationID(producer, key string) string` → `uuid.NewSHA1(idNamespace, []byte(producer+":"+key))` if key non-empty, else `uuid.NewV7()`. `ingest.Build` overwrites `n.ID`.
- **GOTCHA**: never call `scylla.IDTime` on v5 ids; use `CreatedAt`.
- **VALIDATE**: unit tests (deterministic, producer-scoped, v7 without key).

### Task 5: Producer settings + shared record builder
- **ACTION**: `internal/kafkax/client.go`, new `internal/kafkax/events.go`, `internal/relay/relay.go`.
- **IMPLEMENT**: `RequestedRecord(n)` = relay's record + `requestedEvent`; relay calls it. API client adds `kgo.ProducerLinger(KAFKA_LINGER, default 2ms)`, `kgo.RecordDeliveryTimeout(5s)`.
- **GOTCHA**: check the installed franz-go default linger (`go doc github.com/twmb/franz-go/pkg/kgo ProducerLinger`) and set it explicitly so the report states the real value.
- **VALIDATE**: `go test -short ./internal/relay/... ./internal/kafkax/...`.

### Task 6: Recent-notification cache with rank-guarded Lua and fail-open guard
- **ACTION**: create `internal/cache/recent.go`, `internal/cache/guard.go`.
- **IMPLEMENT**:
  - Hash `n:{id}`: `p` = protobuf `NotificationRequested`; `s:<ch>`, `r:<ch>`, `d:<ch>`.
  - `Put`: pipeline `HSET` + `PEXPIRE ttl±10%`; called async from API with a 50 ms context, never blocks the 202.
  - `ApplyStatus([]Update)`: pipelined `EVALSHA` — if the key is missing, create a **stub** (status fields only) with `PEXPIRE 30000`; else `if tonumber(HGET r:<ch> or '0') < rank then HSET s/r/d end` (D7b).
  - `Fill(n)` (used by GET after a Scylla read): Lua merge — set `p` if absent, and for every channel keep the higher of cached rank and Scylla rank; then `PEXPIRE ttl±10%`. Never overwrites a higher cached rank.
  - `Get(id) (*domain.Notification, bool)`: a hash without `p` (stub) counts as a miss.
  - `Guard`: gobreaker around cache calls; open → immediate error; callers treat errors as misses. Client timeouts 50 ms (`ReadTimeout`, `WriteTimeout`, `PoolTimeout`).
  - Metrics `cache_requests_total{cache,result=hit|miss|error|bypass}`, `cache_breaker_state{cache}`.
- **GOTCHA**: stubs must keep the short TTL even if later updates hit them; only `Fill`/`Put` extend TTL to 10 min. The `Put` at accept must also merge (a status may land before `Put` finishes because `Put` is async).
- **VALIDATE**: env-gated tests: out-of-order DELIVERED→SENT keeps DELIVERED; race test — update DELIVERED on missing key, then `Fill` with SENT from "Scylla" → cache shows DELIVERED with payload; stub alone → `Get` miss; breaker opens with Redis stopped and calls return immediately.

### Task 7: Scylla hot store
- **ACTION**: create `internal/store/scylla/hot.go`.
- **IMPLEMENT** `type Hot struct{ S *gocql.Session }`:
  - `Write(ctx, []*domain.Notification)`: bounded concurrent (`errgroup.SetLimit(64)`) single-row `INSERT` — no LWT, no BATCH.
  - `Get(ctx, id)`: as `Store.Get` but channel table `notification_channels_ts`.
  - `ApplyStatus(ctx, id, ch, status, rank, detail)`: `USING TIMESTAMP StatusTimestamp(rank)` (Task 3).
  - Inbox: `Put` (row + counter +1), `List(userID, limit, cursor)` with base64 `PageState`, returning `[]dynamo.InboxItem` to satisfy `rest.Inbox`; `MarkRead` (read row, set read, counter −1 if it was unread).
  - `Connect` option `SCYLLA_DISABLE_DISCOVERY=1` → `DisableInitialHostLookup = true`; per-query contexts: reads 500 ms, writes 2 s.
- **MIRROR**: SCYLLA WRITE PATTERN.
- **GOTCHA**: compose Scylla advertises `127.0.0.1`; pods must skip discovery. Inbox move can be deferred without affecting any rubric item (see Risks).
- **IMPLEMENT (callers)**: in-app worker writes the Scylla inbox (`cmd/worker/main.go:82`, `channels.InApp{Inbox: …}`); API inbox reads use it (`cmd/api/main.go:78`).
- **VALIDATE**: env-gated `hot_test.go`: double write → one row; out-of-order status keeps max rank (incl. QUEUED after DELIVERED); inbox paging newest first.

### Task 8: Ingest becomes Kafka-first
- **ACTION**: `internal/ingest/ingest.go`, new `internal/ingest/publisher.go`.
- **IMPLEMENT**:
  - Interfaces: `Publisher{Publish(ctx, *domain.Notification) error}`, `Reader{Get(ctx, id)}`, `Cache{Put; Get}`.
  - `KafkaPublisher`: `ProduceSync(ctx, rec).FirstErr()` inside a gobreaker; ctx deadline `min(caller, 3s)`; any failure → `ErrUnavailable`.
  - `Accept`: Build → `n.ID = domain.NotificationID(producer, key)` → keep traceparent injection (ingest.go:86-88) → Publish → async `cache.Put` → `Result{NotificationID: n.ID}`.
  - `Get`: cache → owner check; miss → Reader (Scylla, through a breaker) → async fill → owner check.
  - `ACCEPT_MODE=sync-scylla` (A/B "before"): API writes the row to Scylla (`Hot.Write`, one row) **then** produces to Kafka and returns — the classic synchronous dual write. Same store as `kafka` mode, so the A/B isolates sync vs async only (DynamoDB Local is not valid for performance numbers per ADR-018).
  - **Campaigns**: `cmd/campaign/main.go:44` sets `Emitter: dynamo.NewNotifications(...)`, whose rows only reached Kafka through relay. Replace with an adapter satisfying `campaign.Emitter` (`internal/campaign/runner.go:31-33`, `Create(ctx, n, idemKey) (string, bool, error)`) that sets `n.ID = domain.NotificationID(n.Producer, idemKey)` and calls `Publish`. The runner already passes `rw.userID` as the key (runner.go:286), so the key becomes `campaignID:userID` in the adapter to stay unique per campaign.
- **GOTCHA**: don't `Flush` per request; franz-go batches concurrent produces. `AcceptBatch` unchanged. After this task nothing writes `dynamo.Notifications` or needs relay — remove relay from `scripts/dev.sh:13,25` and add `persister`.
- **VALIDATE**: unit tests with fakes: publish error → `ErrUnavailable`; same key twice → same id; cache hit skips reader.

### Task 9: Persister service
- **ACTION**: `internal/persister/persister.go`, `cmd/persister/main.go` (admin `:9116`).
- **IMPLEMENT**: group `persister` on `notifications.requested`, `DisableAutoCommit`, `BlockRebalanceOnPoll`, `FetchMaxWait(50ms)`; accumulate until 500 records or 50 ms since the first; decode → `Hot.Write` through a breaker; commit after success; breaker open → `PauseFetchTopics`, `AllowRebalance`, backoff, probe, `ResumeFetchTopics`. Poison records: log + skip. Metrics `persister_written_total`, `persister_batch_size`, `persister_flush_seconds`, `persister_paused`.
- **MIRROR**: CONSUMER CLIENT PATTERN, SERVICE WIRING.
- **VALIDATE**: unit tests for flush policy and pause; live: 1,000 posts → 1,000 rows; counters equal.

### Task 10: Status service on Scylla + cache
- **ACTION**: `internal/status/consumer.go`, `cmd/status/main.go`.
- **IMPLEMENT**: keep `Applier.Apply(ctx, nid, channel, st, detail)` (consumer.go:24-26); new adapter over `Hot.ApplyStatus` computes `st.Rank()`. After coalescing: Scylla writes (existing parallel loop + retry), then one pipelined `cache.ApplyStatus` (fail-open). `cmd/status/main.go:85` swaps `dynamo.NewStatuses` for the adapter. Update metric help text "DynamoDB" → "store".
- **VALIDATE**: existing coalesce tests; new out-of-order test ends DELIVERED in Scylla and cache.

### Task 11: Transports
- **ACTION**: `grpcapi/server.go`, `rest/{handlers.go,middleware.go}`, `cmd/api/main.go`.
- **IMPLEMENT**: `ErrUnavailable` → `Unavailable` + `retry-after: 1` header / 503 + `Retry-After`; `ErrOverloaded` → `ResourceExhausted` / 429. `grpc.KeepaliveParams(MaxConnectionAge 30s, Grace 10s)` (env `GRPC_MAX_CONN_AGE`). API wiring: producer client, cache Redis, Scylla, readiness = Kafka metadata ping.
- **GOTCHA**: `duplicate` always false — update `grpcapi/server_test.go`, `rest/handlers_test.go`, proto comment.
- **VALIDATE**: `go test -short ./internal/transport/...`; grpcurl twice with same key → same id.

### Phase C — Caching (checkpoint: hit ratios visible)

### Task 12: Two-tier user cache with leases
- **ACTION**: `internal/users/service.go`.
- **IMPLEMENT**:
  - L1 `github.com/hashicorp/golang-lru/v2/expirable` (50k entries, 15 s) — new dependency; explain (bounded + TTL).
  - `Load`: L1 → L2 → lease `SET lease:user:{id} <token> NX PX 3000`; holder loads store, fills via Lua `if GET lease == token then SET value PX ttl±10%; DEL lease end` (stale-set protection); non-holder polls L2 every 10 ms up to 50 ms, then loads directly without filling.
  - `invalidate`: `DEL user:{id} lease:user:{id}` + `PUBLISH user-inval {id}`; subscriber goroutine evicts L1; on resubscribe purge all of L1.
  - Keep "unknown users never cached". All cache calls via `cache.Guard` (fail-open).
  - Metrics `cache_requests_total{cache="user",result="l1_hit|l2_hit|miss|lease_wait|lease_fallback|error"}`.
  - Toggle `USER_L1=off`, `CACHE_LEASE=off` for A/B.
- **GOTCHA**: staleness bound = pub/sub delay, at worst L1 TTL (15 s) if a message is lost — document. Update all call sites: `cmd/api/main.go:70`, `cmd/router/main.go:64`, `cmd/worker/main.go:98`.
- **VALIDATE**: env-gated: 50 concurrent cold loads over two instances → 1 store load; write on A visible on B < 100 ms; cache Redis stopped → Load still succeeds.

### Task 13: Split Redis wiring
- **ACTION**: `internal/config/config.go`, `cmd/*/main.go`, configmap.
- **IMPLEMENT**: `CACHE_REDIS_ADDR` (default `localhost:6381`) for users service + recent cache; `REDIS_ADDR` stays for dedupe, ratelimit, caps, inapp pub/sub.
- **VALIDATE**: after a run, `user:*` keys only on 6381.

### Phase D — Kafka consumers

### Task 14: Per-partition pipelines
- **ACTION**: create `internal/kafkax/partitions.go`.
- **IMPLEMENT**: per franz-go goroutine-per-partition example: `kgo.AutoCommitMarks()`, `OnPartitionsAssigned` starts a goroutine+channel per partition, `OnPartitionsRevoked/Lost` stops and waits for it; `PollFetches` → `EachPartition` dispatch; each partition runs records with bounded parallelism, `ProduceSync` outputs, and an offset tracker marks only the highest contiguous completed offset (`MarkCommitRecords`). `CONSUMER_MODE=partition` (default) | `batch` (old `ProcessBatches`).
- **GOTCHA**: client options differ per mode (no `BlockRebalanceOnPoll` in partition mode) — build them in `cmd/router` / `cmd/worker` per mode. On revoke: **cancel** the partition's context first (retry-tier records may be sleeping in `waitUntilDue`, `internal/worker/consumer.go:101-120`, for up to 30 min — waiting for them would stall the rebalance), let finished records be marked, then `CommitMarkedOffsets` synchronously. Unfinished records are redelivered to the new owner (at-least-once; dedupe covers it).
- **VALIDATE**: tracker unit test (complete 3,1,2 → marks 1 then 3).

### Task 15: Retry jitter
- **ACTION**: `internal/worker/consumer.go:81`.
- **IMPLEMENT**: due = now + `d/2 + rand.N(d/2)` ("equal jitter", tiers stay ordered); `RETRY_JITTER=off` for A/B. Report explains why not full jitter.
- **VALIDATE**: 10k samples within [d/2, d) and spread.

### Phase E — Resilience

### Task 16: Adaptive concurrency limiter
- **ACTION**: create `internal/overload/limiter.go`.
- **IMPLEMENT**: Gradient2: EWMA `shortRTT` (~10 samples) and `longRTT` (~600); `gradient = clamp(longRTT/shortRTT, 0.5, 1)`; `newLimit = limit*gradient + sqrt(limit)`; `limit = 0.8*limit + 0.2*newLimit`; bounds [20, 2000]. `Acquire(priority)`: high may use the whole limit; low only 70% (30% reserved, matching the 70/30 lane split in ADR-005). Metrics `limiter_limit`, `limiter_inflight`, `limiter_rejected_total{priority}`. `LIMITER=off` toggle. gRPC interceptor after auth reads priority/category from the decoded request (default by category like `Build`); REST: acquire in `create` after decoding; GET counts as high.
- **GOTCHA**: only successful requests feed RTT; release exactly once (defer).
- **VALIDATE**: fake-clock tests: rising RTT shrinks limit; low rejected before high.

### Task 17: Breakers and timeouts audit
- **ACTION**: producer (T8), persister (T9), cache (T6), Scylla reads in Get (T8).
- **IMPLEMENT**: timeouts table in the report: produce 3 s (delivery timeout 5 s), Scylla read 500 ms / write 2 s, cache Redis 50 ms, state Redis as configured, provider `SendTimeout`. Check `grep -rn "context.Background()" internal/ingest internal/transport internal/persister` is empty in request paths.
- **VALIDATE**: chaos runs (T22).

### Phase F — Kubernetes (checkpoint: `kubectl get hpa -n notifications` shows live targets)

### Task 18: Images and kind bootstrap
- **ACTION**: `Makefile` (`images` + `persister`; `kind-up`, `kind-down`), `scripts/kind.sh`.
- **IMPLEMENT**: `brew install kind k6` (user approved both); `kind create cluster --name notif --config deploy/k8s/kind-config.yaml`; `kind load docker-image` each image; metrics-server pinned `components.yaml` + `--kubelet-insecure-tls` patch; KEDA pinned release YAML via `kubectl apply --server-side` (pick the 2.x release supporting the kind node's K8s version); apply overlay; DNS check `kubectl run dns --rm -it --image=busybox:1.36 -- nslookup host.docker.internal`.
- **GOTCHA**: if `host.docker.internal` doesn't resolve in pods, add a CoreDNS `hosts` entry for the Docker host gateway (script detects it). Add 50051→30051 to kind-config.
- **VALIDATE**: 3 nodes Ready; `kubectl top nodes`; KEDA CRDs present.

### Task 19: Manifests
- **ACTION**: base + overlay + monitoring + test.
- **IMPLEMENT**:
  - `base/persister.yaml` (shape of `router.yaml`).
  - `base/api.yaml`: container port `grpc 50051` + Service port.
  - `base/keda.yaml`: `persister` ScaledObject (group `persister`, topic `notifications.requested`, lagThreshold 1000).
  - Remove `relay.yaml` from base kustomization (note in ADR-002/004).
  - Overlay: delete the two `$patch: delete` blocks; HPA `api` min 1 / max 6 / 60%; ScaledObjects min 1, max 4 (persister/router/status), 3 (workers), `cooldownPeriod 60`, `bootstrapServers host.docker.internal:29092,…:29094,…:29096`; ConfigMap: `KAFKA_BROKERS` same, `REDIS_ADDR host.docker.internal:6380`, `CACHE_REDIS_ADDR host.docker.internal:6381`, `SCYLLA_HOSTS host.docker.internal:9042`, `SCYLLA_DISABLE_DISCOVERY "1"`, `DYNAMO_ENDPOINT http://host.docker.internal:8000`, `KAFKA_PARTITIONS_MAX "12"`, `PPROF "1"`; api requests `cpu: 250m`, limit `cpu: 1` (HPA % is relative to requests — explain); drop `deps/*.yaml` and the migrate Job (migrate runs from host); NodePorts 30081 http, 30051 grpc; lagexporter → compose Kafka.
  - `overlays/local/monitoring/`: kube-state-metrics (pinned), Prometheus agent (`--enable-feature=agent`) scraping annotated pods, kube-state-metrics and kubelet cAdvisor, `remote_write` → `http://host.docker.internal:9090/api/v1/write`, external label `cluster: kind`.
  - `manifests_test.go`: `TestLocalOverlayIsSelfContained` (lines 170-174) currently **requires** no HPA/ScaledObject in the local overlay — invert it to require them, and pass the compose deps as `external` to `checkOverlay` (line 74) since the overlay no longer ships Kafka/Redis/DynamoDB. Add: persister Deployment, persister ScaledObject, api Service port 50051. `TestBaseManifestsAreConsistent` (line 139) must tolerate relay's absence.
- **GOTCHA**: zone `topologySpreadConstraints` is `ScheduleAnyway` → harmless on kind.
- **VALIDATE**: `make k8s-test`; server dry-run; HPA `TARGETS` numeric after apply.

### Phase G — Observability

### Task 20: pprof + SIS #4 Grafana row
- **ACTION**: `observability.go`, dashboard JSON.
- **IMPLEMENT**: `PPROF=1` → `net/http/pprof` on the admin mux. Row **"SIS #4: scale-out and resilience"**:
  1. Accept rate + server p50/p95/p99 (`grpc_request_duration_seconds{method="CreateNotification"}`); k6 client p95/p99
  2. k6 target vs achieved rate, errors by gRPC code, dropped iterations
  3. Replicas per deployment (`kube_deployment_status_replicas`), HPA desired vs current (`kube_horizontalpodautoscaler_status_desired_replicas` / `_current_replicas`)
  4. CPU per pod and % of request
  5. Consumer lag by group (incl. `persister`)
  6. Persister batch size / flush latency / paused
  7. Cache hit ratio by cache and tier, lease waits, cache breaker state
  8. Limiter limit vs in-flight, rejected by priority
  9. Breaker states (producer, scylla, cache, provider)
  10. Reconciliation: accepted vs persisted vs routed
  11. Scylla ops/s and p99 (reuse SIS #3 queries), Kafka produce rate
- **VALIDATE**: JSON parses; panels show data in a smoke run.

### Phase H — Measurements, load test, analysis, report

### Task 21: k6 gRPC step ramp
- **ACTION**: `loadtest/k6/grpc-ramp.js`.
- **IMPLEMENT**: `k6/net/grpc`, `client.load(['../../proto'], 'notification/api/v1/notification_service.proto')`, connect once per VU (`plaintext: true`), metadata `authorization: 'ApiKey ' + KEY` (format from `internal/auth/auth.go:43-45`). `ramping-arrival-rate`, `preAllocatedVUs 200`, `maxVUs 2000`, stages 500 → 1k → 2k → 3k → 4k → 6k → 8k → 10k → 12k req/s, 2 min each with 15 s ramps; `stage` tag per step; template `loadtest`, push+inapp, 10% marketing.
- **SEEDING (required)**: the router suppresses unknown users (`internal/router/router.go:79-80`), so random ids would only measure suppression. Add a `-seed-only` flag to `cmd/loadgen` (reuses `seed()` at `cmd/loadgen/main.go:164-189`, which creates `lt-%04d` users with a device and the `loadtest` template); seed `USERS=10000` once per reset; k6 picks `user_id = 'lt-' + String(Math.floor(Math.random()*USERS)).padStart(4,'0')` — the same format as `main.go:91`. The 10,000-user working set also makes the user-cache A/B meaningful (fits L1). Run with `GOMAXPROCS=2 k6 run -o experimental-prometheus-rw --summary-export loadtest/results/sis4-ramp-<mode>.json` and `K6_PROMETHEUS_RW_TREND_STATS='p(50),p(95),p(99),max'`.
- **GOTCHA**: report `dropped_iterations`; k6 CPU shares the laptop — report it.
- **VALIDATE**: 1-min smoke at 200 req/s, 0 errors.

### Task 22: A/B measurements per rubric item (`scripts/sis4.sh <step>`)
- **ACTION**: create `scripts/sis4.sh` mirroring `scripts/sis3.sh` (`say`, Grafana annotation per step, k6 summary JSON to `loadtest/results/sis4-*.json`, 3 reps, medians; toggles via `kubectl set env` + `rollout status`).
- **IMPLEMENT** steps:
  1. `async`: `ACCEPT_MODE=sync-scylla` (synchronous DB write + produce) vs `kafka` (produce only), same store, 1,000 and 2,000 req/s, api fixed 1 replica → accept p50/p95/p99 and max sustainable rate. The old DynamoDB Local numbers from `docs/benchmarks.md` appear only as historical context, labelled as a different store.
  2. `cache-get`: create + 3 GET polls, `RECENT_CACHE=off` vs on → GET p95/p99, Scylla reads/s, hit ratio.
  3. `cache-users`: `USER_L1=off` vs on → cache-Redis ops/s, routing p99; `FLUSHALL` on cache Redis under load with `CACHE_LEASE=off` vs on → DynamoDB Local reads/s spike.
  4. `consumers`: mockprovider 5% requests at 2 s; `CONSUMER_MODE=batch` vs `partition` → worker throughput, end-to-end p99.
  5. `jitter`: provider 100% errors for 20 s; `RETRY_JITTER=off` vs on → provider request-rate shape.
  6. `shed`: 1.5× knee rate; `LIMITER=off` vs on → high-priority p99, rejections by priority.
  7. `chaos`: 1,000 req/s creates + GET polls starting ≥ 1 s after each create; stop cache Redis 60 s → expected: no 5xx, creates unaffected, GET p99 up and Scylla reads up, hit ratio 0 then recovery; a GET issued before the persister flushes may return NOT_FOUND while the cache is down — count and report these, don't hide them. Stop Scylla 60 s → accept p99 flat, persister paused, lag grows then drains, reconciliation equal; GETs on cache misses fail fast (breaker) — report the count.
  8. `hpa`: Task 21 ramp with api fixed at 1 replica (HPA deleted), then with HPA → knee, replicas over time, p99 per stage.
  - `reset`: restart DynamoDB Local (benchmarks problem #5), truncate Scylla tables, recreate topics.
- **VALIDATE**: each step re-runnable alone and writes JSON + annotation.

### Task 23: Bottleneck analysis
- **ACTION**: collect evidence at the knee stage of the HPA ramp.
- **IMPLEMENT**: USE table (laptop CPU, Docker VM memory, Kafka broker CPU, Scylla shard utilization, cache Redis CPU, DynamoDB Local CPU), RED per service; `kubectl port-forward` + `go tool pprof -top`/`-png` of `/debug/pprof/profile?seconds=30` from the most saturated pod into `images/sis4/`; Little's law check on workers. Output: ranked bottlenecks with evidence and proposed fixes, each labelled **measured** or **reasoned**. Candidates to confirm or reject: shared laptop CPU; API protobuf + produce CPU; router user loads on cache miss; status amplification (~8×) into Scylla.
- **VALIDATE**: every claim cites a screenshot or result file.

### Task 24: Screenshots
- **ACTION**: chrome-devtools MCP (as in SIS #3), fixed time range per run, into `images/sis4/` with descriptive names (`hpa-replicas-ramp.png`, `chaos-scylla-lag.png`, …).
- **VALIDATE**: every image referenced in the report exists; captions state run and time range.

### Task 25: Report, ADRs, README
- **ACTION**: `SIS4_report.md`, ADRs 019 (Kafka-first + deterministic ids), 020 (Scylla hot store), 021 (cache tiers, leases, invalidation, Redis split), 022 (overload control, breakers, jitter); update ADR 002/004/008/015/018 statuses, `docs/kubernetes.md` verification table, README summary + link; fix stale `docs/sis3-database-tuning.md` references in ADR-018 and `scripts/sis3.sh` while there.
- **IMPLEMENT** report structure (mirrors README/SIS #3): task → caveats (laptop, Docker VM, DynamoDB Local for low-rate data) → artefacts table → 1 architecture before/after → 2 decisions D1–D24 with references → 3 caching → 4 async processing with Kafka → 5 resilience + chaos → 6 Kubernetes + HPA → 7 load test (capacity curve) → 8 bottleneck analysis → 9 what to improve next → sources.
- **VALIDATE**: all numbers trace to `loadtest/results/sis4-*`; no Claude attribution anywhere.

---

## Testing Strategy

### Unit Tests

| Test | Input | Expected Output | Edge Case? |
|---|---|---|---|
| `TestNotificationIDDeterministic` | same producer+key | equal ids | |
| `TestNotificationIDScopedByProducer` | two producers, same key | different ids | yes |
| `TestNotificationIDWithoutKeyIsV7` | empty key | version 7 | |
| `TestAcceptPublishFailureIsUnavailable` | publisher error | `ErrUnavailable` | yes |
| `TestGetServedFromCache` | cache hit | reader not called | |
| `TestGetOtherProducerLooksMissing` | cache hit, other producer | `ErrNotFound` | yes |
| `TestRecentCacheRankGuard` (live) | DELIVERED then SENT | DELIVERED kept | yes |
| `TestRecentCacheNoPartialEntry` (live) | status on missing key | key absent | yes |
| `TestUserCacheLeaseSingleLoad` (live) | 50 concurrent cold loads, 2 instances | 1 store load | yes |
| `TestUserCacheStaleSetRejected` (live) | invalidate during fill | fill discarded | yes |
| `TestUserCacheL1InvalidatedByPubSub` (live) | write on A | B fresh < 100 ms | |
| `TestUserCacheFailOpen` (live) | cache Redis stopped | Load ok | yes |
| `TestPartitionTrackerContiguous` | complete 3,1,2 | marks 1 then 3 | yes |
| `TestPersisterFlushBySize` / `ByTime` | 500 records / 1 record + 50 ms | one write each | |
| `TestPersisterPausesWhenBreakerOpen` | writer fails | paused, no commit | yes |
| `TestRetryJitterBounds` | 10k samples | in [d/2,d), spread | |
| `TestLimiterShrinksOnLatency` | rising RTT | limit decreases | |
| `TestLimiterPriorityReserve` | in-flight at 75% of limit | low rejected, high admitted | yes |
| `TestHotStoreSemantics` (live Scylla) | double write, out-of-order status, inbox paging | one row, max rank, newest first | yes |
| `manifests_test` | rendered overlay | persister + HPA + grpc port | |

### Edge Cases Checklist
- [x] Empty idempotency key (v7 path)
- [x] Maximum size input (16 KB, unchanged)
- [x] Invalid types (unchanged validation)
- [x] Concurrent access (leases, limiter, partition tracker)
- [x] Network failure (Kafka, cache Redis, Scylla down)
- [ ] Permission denied (auth unchanged, out of scope)
- [x] Status before row exists (upsert)
- [x] Rebalance during processing (commit on revoke)

---

## Validation Commands

### Static Analysis
```bash
go build ./... && go vet ./... && golangci-lint run ./...
```
EXPECT: zero errors

### Unit Tests
```bash
go test -race -short ./...
```
EXPECT: all pass

### Integration Tests (compose stack up)
```bash
REDIS_ADDR=localhost:6380 CACHE_REDIS_ADDR=localhost:6381 SIS3_SCYLLA_HOSTS=localhost:9042 \
KAFKA_BROKERS=localhost:9092,localhost:9094,localhost:9096 go test -race ./internal/...
```
EXPECT: all pass; new cache/store tests not skipped

### Manifests
```bash
make k8s-test
kubectl kustomize deploy/k8s/overlays/local | kubectl apply --dry-run=server -f -
```
EXPECT: pass (server dry-run after KEDA CRDs installed)

### Cluster
```bash
./scripts/kind.sh up && kubectl -n notifications get pods,hpa,scaledobjects
```
EXPECT: pods Ready; HPA targets numeric

### Smoke
```bash
grpcurl -plaintext -H 'authorization: ApiKey demo-key' \
  -d '{"user_id":"u1","template_id":"welcome","category":"transactional","channels":["push"],"idempotency_key":"k1"}' \
  localhost:50051 notification.api.v1.NotificationService/CreateNotification
```
EXPECT: same id twice; GET returns it immediately; row in Scylla within a second

### Manual Validation
- [ ] Grafana SIS #4 row has data from kind pods and k6
- [ ] HPA ramp: api replicas rise from 1 and fall after cooldown
- [ ] Chaos: cache Redis stop → 0 errors; Scylla stop → accept p99 flat, lag drains, reconciliation equal
- [ ] Overload: marketing rejected before transactional

---

## Acceptance Criteria
- [ ] Every rubric item has a measured before/after, a Grafana panel, a screenshot in `images/sis4/` and a section in `SIS4_report.md`
- [ ] HPA and KEDA visibly scale pods on kind during the ramp
- [ ] k6 step-ramp results saved in `loadtest/results/`
- [ ] Bottleneck analysis with USE/RED + pprof evidence and ranked proposals
- [ ] Tests and lint pass; manifests test updated
- [ ] Every decision D1–D24 explained with its trade-off and reference

## Completion Checklist
- [ ] Code follows discovered patterns (config structs, `app.Run`, sentinel errors, promauto, slog)
- [ ] One-line function comments only
- [ ] No Claude contributor/co-author lines
- [ ] No hardcoded addresses outside config/env defaults
- [ ] `notification_platform.md` untouched
- [ ] Measured vs reasoned labelling in the report

## Risks
| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Docker VM (10 GB) out of memory (compose deps + 3 kind nodes + pods) | High | OOMKills pollute results | Stop unrelated containers; Scylla 1G; HPA max 6, KEDA max 3–4; report memory |
| Laptop CPU is the real bottleneck (kind + compose + k6 on 8 CPUs) | High | Small scale-out gain | Valid USE finding; report per-pod vs total CPU; cap k6 |
| Pods can't reach compose deps (`host.docker.internal`, Kafka advertised listeners) | Medium | Nothing connects | kcat + busybox checks in Tasks 1 and 18 before deploying apps |
| Scylla driver discovers `127.0.0.1` from pods | High | Connection failures | `DisableInitialHostLookup` (Task 7) |
| KEDA scaling → rebalance storms → reprocessing | Medium | Inflated counts | Commit on revoke; dedupe; cooldown 60 s |
| Retried idempotency key re-routes the notification | Low | Extra status events, row `created_at` moves | Constant rank base (D3b) keeps final status correct; worker dedupe (24 h) blocks the duplicate send; documented in D3 |
| Unseeded k6 users get suppressed | High if missed | All delivery-side measurements meaningless | Seeding step in Task 21 is mandatory in `scripts/sis4.sh reset` |
| XL scope | High | Time | Phase checkpoints; inbox-on-Scylla part of Task 7 can be deferred (no rubric item depends on it) |
| k6 can't hold arrival rate | Medium | Misleading curve | Report `dropped_iterations`; raise VUs |

## Notes
- The DynamoDB Streams outbox + relay (ADR-004) leave the system entirely: the API and campaigns publish to Kafka directly. Relay code stays in the repo (not deployed); mark ADR-004 superseded by ADR-019.
- Defaults chosen without asking (listed for the user to veto): relay and migrate Job dropped from the cluster; limiter reserves 30% for high priority (mirrors the 70/30 lane split); HPA api max 6, KEDA max 3–4; L1 TTL 15 s; recent cache TTL 10 min, stubs 30 s; lease 3 s with 50 ms wait; cache Redis 256 MB; Scylla 1 GB; ramp stages up to 12K req/s.
- Postgres has no hot-path role after SIS #4 (D2); SIS #3's Postgres work stays the reference for SQL-shaped data — say so in the report.
- Improvement advice for the report (CLAUDE.md):
  1. Status amplification (~8 events per notification) is the largest write stream; collapse intermediate states or emit only the final outcome per attempt.
  2. Users/templates still live on DynamoDB Local; caches hide it except on cold start — move them in a later step.
  3. Kafka-first loses `duplicate=true`; add the Redis gate as an optional mode if producers need it.
  4. Next fixes come from the ranked list in Task 23.
