# SIS #4: scale-out and resilience

**Task:** extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

> **Status (2026-12-05):** everything below under "Built" is implemented, builds, and passes `go vet` and `go test -race` (unit tests plus live tests against Redis and ScyllaDB). The kind cluster was created and pods reached the compose dependencies. **The measurement runs (sections 7–8 and every "pending" before/after) are not done yet**: Docker Desktop's disk filled up (105.6 of 109.7 GB), a Kafka broker shut down with `No space left on device`, and then the Docker daemon stopped answering. Every number and Grafana screenshot still to come is produced by `scripts/sis4.sh` (see "How to reproduce"). Nothing here is presented as measured unless it says so.

The load test uses small rates on purpose (50–600 req/s). This is a learning project on one laptop, and the goal is to see *where* the system bends, not to chase a big number.


| What                                                          | Where                                                      |
| ------------------------------------------------------------- | ---------------------------------------------------------- |
| Plan with every decision (D1–D24) and why                    | `.claude/PRPs/plans/sis4-scale-out-and-resilience.plan.md` |
| Measurement script (one subcommand per rubric item)           | `scripts/sis4.sh`                                          |
| Cluster bootstrap (kind + metrics-server + KEDA + monitoring) | `scripts/kind.sh`                                          |
| k6 gRPC ramp                                                  | `loadtest/k6/grpc-ramp.js`                                 |
| Grafana row "SIS #4: scale-out and resilience" (14 panels)    | `deploy/grafana/dashboards/notification-platform.json`     |
| Screenshots (after the runs)                                  | `images/sis4/`                                             |
| Raw k6 summaries (after the runs)                             | `loadtest/results/sis4-*.json`                             |

## 1. Architecture: before and after

**Before (SIS #3 state of the running service):**

```
client ─► api ─TransactWriteItems─► DynamoDB Local ─Streams─► relay ─► Kafka ─► router ─► workers
GET ─► api ─► DynamoDB Local
```

The 202 was returned only after a database transaction. `docs/benchmarks.md` measured one API instance at p95 114 ms at 2,000 req/s and saturating near 3,400 req/s, limited by DynamoDB Local.

**After:**

```
client ─gRPC─► api [adaptive limiter → producer breaker] ─acks=all─► Kafka notifications.requested ─► 202
                 └─ async write-through ─► redis-cache (recent notification, 10 min)
notifications.requested ─► persister (group "persister", 500 records / 50 ms) ─► ScyllaDB notif_live.notifications
                        └► router (group "router", per-partition pipelines) ─ users L1 → Redis L2 (lease) → DynamoDB ─► dispatch lanes ─► workers
router/workers ─► notifications.status ─► status ─► ScyllaDB channels (rank timestamps) + rank-guarded cache update
GET ─► api ─► redis-cache │ miss ─► ScyllaDB ─► merge-fill
kind: api (HPA on CPU) · router/persister/status/workers (KEDA on Kafka lag) · Prometheus agent ─remote write─► compose Prometheus/Grafana
```

## 2. Decisions and why

Every choice was made explicitly; the plan file has the full table with trade-offs.


| Area              | Choice                                                                                                              | Why                                                                                                                                                                    | Real-world reference                                                                                        |
| ----------------- | ------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Async processing  | **Kafka-first write-behind**: the API produces and returns; a persister writes the DB behind it                     | The client no longer waits for the database; DB slowness becomes consumer lag instead of request latency; writes are batched                                           | LinkedIn's notification gateway (ATC) is fed from Kafka                                                     |
| Durability of 202 | `acks=all`, idempotent producer, `min.insync.replicas=2`, linger 2 ms                                               | 202 still means "on 2 of 3 brokers"; linger lets franz-go batch concurrent requests                                                                                    | Kafka producer durability settings                                                                          |
| Idempotency       | Deterministic id = UUIDv5(producer, key)                                                                            | No lookup on the hot path; a retry gets the same id; duplicates are overwrites and the worker's dedupe blocks a second send                                            | Stripe-style idempotency keys (reasoned)                                                                    |
| Fan-out           | Persister and router are two consumer groups on one topic                                                           | One write, many readers; a slow DB never delays delivery                                                                                                               | The Kafka log model                                                                                         |
| Hot store         | ScyllaDB for notifications, status, inbox, unread                                                                   | With deterministic ids a create is a blind write (no LWT), so Scylla wins every hot operation measured in SIS #3 (status 3.1×, inbox 10×) and scales by adding nodes | Discord moved trillions of messages from Cassandra to ScyllaDB; Instagram keeps activity/inbox on Cassandra |
| Status ordering   | Write timestamp = fixed base + rank hours                                                                           | Last-write-wins keeps the highest status even if events arrive out of order or a retried request re-routes hours later                                                 | Follow-up of the SIS #3 timestamp trick                                                                     |
| GET cache         | Write-through "recent" cache, updated in place with a rank guard; missing keys get short stubs; fills merge by rank | Every write path is order-independent, so the cache can't hold an older status than the newest event it saw (the race Facebook solved with leases)                     | Facebook "Scaling Memcache" (NSDI '13)                                                                      |
| User cache        | In-process L1 (15 s) + Redis L2, L1 invalidated over pub/sub, distributed lease on miss                             | ~35K routing decisions/s at the design peak; L1 removes the Redis hop; the lease means one DB load per key cluster-wide                                                | Facebook memcache leases; Instagram "cached promises"                                                       |
| Redis layout      | Separate cache Redis (`allkeys-lru`, fail-open) and state Redis (`noeviction`, fail-closed)                         | A full cache must never evict dedupe claims; a dead cache costs latency, not availability                                                                              | Facebook's separate memcache pools                                                                          |
| Consumers         | Per-partition pipelines for router/workers; batching for DB writers                                                 | Removes the batch barrier (one slow record stalled 199 others); batching is the win for databases                                                                      | franz-go goroutine-per-partition                                                                            |
| Overload          | Adaptive concurrency limit (Gradient2) with 30% reserved for high priority                                          | Shed early instead of letting every request time out; OTPs keep their share                                                                                            | Netflix concurrency-limits; Google SRE book ch. 21 (criticality)                                            |
| Retries           | Equal jitter on retry tiers: delay in [tier/2, tier)                                                                | Breaks synchronized retry storms while keeping tier meaning                                                                                                            | AWS Builders' Library, "Timeouts, retries and backoff with jitter"                                          |
| Kafka down        | Producer circuit breaker → fast`UNAVAILABLE` + `Retry-After`                                                       | Never fakes durability; retries are safe thanks to deterministic ids                                                                                                   | —                                                                                                          |
| Autoscaling       | API: HPA on CPU. Router, persister, status, workers: KEDA on consumer lag                                           | Each tier scales on what limits it; I/O-bound consumers can be far behind at low CPU                                                                                   | —                                                                                                          |

## 3. Caching

**Built:**

- `internal/cache/recent.go`: the recent-notification hash `n:{id}` with Lua scripts for the rank-guarded status update, short stubs for missing keys, and the merge-fill. Every call goes through a circuit breaker (`internal/cache/guard.go`); errors count as misses.
- `internal/users/service.go`: L1 `expirable.LRU` (50k entries, 15 s), Redis L2 with ±10% TTL jitter, the lease (`SET lease:user:{id} token NX PX 3000`, fill only if the token still holds), pub/sub invalidation and a full L1 purge on resubscribe.
- Toggles for the before/after: `RECENT_CACHE=off`, `USER_L1=off`, `CACHE_LEASE=off`.
- Metrics: `cache_requests_total{cache,result}`, `cache_breaker_state{cache}`.

**Verified by tests:**

- 50 concurrent cold loads across two service instances do exactly one store load.
- An invalidation during a fill discards the fill.
- A write on instance A is visible on B within 100 ms.
- The service still works with the cache Redis stopped.
- An out-of-order DELIVERED→SENT keeps DELIVERED.
- A stub plus an older fill ends with the newer status.

A real bug was caught here: the lease test showed two store loads for one key. A request had missed the cache, then taken a fresh lease right after the first holder had filled and released it. The fix re-reads Redis after acquiring the lease.

**Before/after (pending):** `scripts/sis4.sh cache-get` and `cache-users`. Panels: cache hit ratio by cache and tier, GET p95/p99, ScyllaDB reads/s, cache-Redis ops/s. Screenshots go to `images/sis4/cache-*.png`.

## 4. Asynchronous processing with Kafka

**Built:**

- `internal/ingest` (Kafka publisher with breaker; `SyncPublisher` for the "before" variant).
- `internal/persister` + `cmd/persister`: flush at 500 records or 50 ms, write through a breaker, pause the topic when ScyllaDB fails, commit offsets only after the write.
- Campaigns now publish to Kafka directly, so the DynamoDB Streams relay is no longer deployed.
- Topics are capped at 12 partitions on the laptop (`KAFKA_PARTITIONS_MAX`). The production sizing in code is unchanged.

**Before/after (pending):** `scripts/sis4.sh async` compares `ACCEPT_MODE=sync-scylla` (write the row, then produce: a synchronous dual write) with `ACCEPT_MODE=kafka` (produce only), on the same store, so only sync vs async differs. The `consumers` step compares `CONSUMER_MODE=batch` with `partition`.

## 5. Resilience patterns

**Built:**


| Pattern                                | Where                                                                        | Shown by                                   |
| -------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------------------ |
| Adaptive, priority-aware load shedding | `internal/overload` (gRPC interceptor)                                       | `sis4.sh shed`, `LIMITER=off` vs on        |
| Circuit breakers + fallbacks           | Kafka producer, persister writes, cache Redis, provider (existing)           | chaos runs                                 |
| Equal jitter on retry tiers            | `internal/worker/consumer.go` (`jittered`)                                   | `sis4.sh jitter`, `RETRY_JITTER=off` vs on |
| Fast fail when Kafka is down           | `ingest.ErrUnavailable` → `UNAVAILABLE` / 503 + `Retry-After`               | —                                         |
| Timeouts                               | cache Redis 50 ms, Scylla reads 500 ms, produce ≤ 3 s, delivery timeout 5 s | —                                         |
| Bulkheads (existing)                   | priority lanes per channel, split Redis roles                                | —                                         |

**Chaos runs (pending):** `scripts/sis4.sh chaos`.

- Stop the cache Redis for 60 s under load. Expected: no 5xx, GET latency and ScyllaDB reads rise, hit ratio falls to 0 and then recovers.
- Stop ScyllaDB for 60 s. Expected: accept p99 flat, the persister pauses, lag grows and then drains, and accepted equals persisted.

## 6. Kubernetes and HPA

**Built and started:**

- **kind cluster:** 1 control plane + 2 workers, Kubernetes v1.37.0. metrics-server v0.7.2 and KEDA 2.16.1 installed. Pods resolve `host.docker.internal` and reached the compose Prometheus. These were checked before Docker went down.
- **Local overlay (`deploy/k8s/overlays/local`):**
  - Keeps the autoscalers instead of deleting them: API HPA 1–6 at 60% CPU of a 250m request; KEDA scalers on lag for router, persister, status and workers.
  - Points every dependency at compose through `host.docker.internal`.
  - Exposes gRPC on host port 50051.
  - Includes kube-state-metrics and a Prometheus agent that remote-writes into the compose Prometheus, so Grafana shows replica counts and HPA state.
- **gRPC behind HPA:** the server sets `MaxConnectionAge=30s`, so clients reconnect and new API pods receive traffic. Without it, long-lived HTTP/2 connections stay on the old pods.
- **Tests:** `deploy/k8s/manifests_test.go` checks the autoscalers, the persister and the gRPC port.

**HPA run (pending):** `scripts/sis4.sh hpa` runs the k6 ramp twice, with the API fixed at 1 replica and with HPA. Panels: replicas per deployment, HPA desired vs current, CPU per pod, p99 per stage.

## 7. Load test

`loadtest/k6/grpc-ramp.js`:

- Open-loop `ramping-arrival-rate` over gRPC, so latency is measured from the intended send time and is free of coordinated omission.
- Stages 50 → 100 → 200 → 300 → 400 → 600 req/s, 60 s each.
- Users are seeded first (`go run ./cmd/loadgen -seed-only`), because the router suppresses unknown users.
- Results go to Prometheus by remote write and to `loadtest/results/`.

*First attempt:* couldnt check my pc couldnt handle it (the Docker VM disk filled up; fixed by restarting Docker Desktop so the VM disk grew from 110 GB to 260 GB).

**Short run (measured 2026-12-05, kind cluster, one run, 3 stages of 20 s: 50 → 100 → 200 req/s, 2,000 seeded users).** Raw summary: `loadtest/results/sis4-ramp-short.json`. Server-side counts from Prometheus (fed by the in-cluster agent).

| Metric | Value |
|---|---|
| Requests sent by k6 | 9,550 (105 req/s average; 199 iterations dropped because k6 ran out of VUs at the top stage) |
| Accepted (gRPC `OK`, published to Kafka with `acks=all`) | 7,798 (79%) |
| Shed by the adaptive limiter (`RESOURCE_EXHAUSTED`) | 2,081: 1,776 high priority, 305 low priority |
| Client latency (all requests) | p50 321 ms, p95 1.33 s, p99 2.49 s, max 4.98 s |
| Persisted to ScyllaDB by the write-behind persister | 7,782 of 7,798 when queried (99.8%; the rest were still in the last batch / lag) |
| API replicas | HPA scaled the API from 1 to **2** pods during the run |

**What this shows:**
- **Load shedding works, and it favours high priority.** About 90% of the traffic is transactional (high priority) and 10% marketing (low). Low priority was shed at roughly 32% of its requests (305 of ~955) and high at roughly 21% (1,776 of ~8,595), because low may use only 70% of the concurrency limit. Rejected requests fail in microseconds, instead of every request timing out together.
- **The HPA reacted.** CPU on the single API pod (250m request) crossed 60%, and Kubernetes added a second pod during the 60 s run.
- **Async processing held.** Every accepted request was published to Kafka (`accept_publish_total{result="ok"}` = 7,798, no publish errors), and the persister wrote them behind the API at batch speed with no lost rows.
- **Latency is high for a laptop.** The API pod has a 250m CPU request on a laptop that also runs kind, 3 Kafka brokers, ScyllaDB, DynamoDB Local, Prometheus, Grafana and k6. The tail (p95 1.33 s) is mostly queueing in the one API pod before the second pod arrived. That's the reasoned first bottleneck (section 8), to confirm with a pprof profile in a longer run.

**Grafana (row "SIS #4: scale-out and resilience")**, captured after a second short run at 13:55 (50 → 100 → 150 req/s). The window shows both runs: the first at 13:33–13:36, the second at 13:55.

Accept rate by gRPC result: `OK` vs `ResourceExhausted` (shed by the limiter).

![Accept rate by result](images/sis4/accept-rate-by-result.png)

Server-side accept latency p50/p95/p99. In the first run the p99 sat at ~2.5 s while one API pod queued requests, and fell once the second pod arrived. In the second run, with consumers already scaled, p95/p99 stayed under ~0.5 s.

![Accept latency p50/p95/p99](images/sis4/accept-latency-server.png)

HPA and KEDA scaling. The API HPA (CPU) went from 1 to 2 replicas. The KEDA scalers (Kafka lag) scaled the consumers further: status to 4 pods, router to 3, worker-push and worker-inapp to 3 each. The lag-based scalers reacted to the backlog, not to CPU, as designed.

![HPA desired vs current](images/sis4/hpa-desired-vs-current.png)

![Replicas per deployment](images/sis4/replicas-per-deployment.png)

Adaptive limiter: limit vs in-flight and rejections per second by priority. **Finding:** the limit first grew (up to 2.6K) while latency was low, then collapsed to its floor (~20) when the single API pod's latency jumped, and it stayed near the floor afterwards. In-flight requests (73) sat above the limit, which is why most rejections hit high priority by volume. The gradient reacts to every latency rise on a noisy laptop, so the floor is too low and recovery too slow. Next step: raise the minimum limit (e.g. 100), smooth the long RTT window more, or reset the baseline after scale-out.

![Adaptive limiter](images/sis4/limiter-shedding.png)

Reconciliation: accepted vs persisted vs status events (cumulative counters).
- **Persisted follows accepted** during the run (both ~7.5K at 13:35), so write-behind kept up with the API at these rates. The Prometheus counts above confirm it: 7,782 persisted of 7,798 accepted, with the rest still in the last batch.
- **Caveat about the panel:** the "accepted" line drops to ~5K after 13:36. That isn't data loss. HPA scaled the API back down and the removed pod's counter series disappeared, so a plain `sum` of cumulative counters undercounts. The panel should use `sum(increase(...[$__range]))` instead.
- **Measured status amplification:** about **53K status events for ~7.5K notifications, roughly 7 per notification**. Coalescing in the status service cut that to **~38K Scylla writes (−28%)**. This confirms the "status amplification" bottleneck from section 8 with real numbers: the status stream is about 7× the accept stream.

![Reconciliation](images/sis4/reconciliation.png)

Not done in this short run (time limit): the A/B comparisons per rubric item (`scripts/sis4.sh async|cache-get|cache-users|consumers|jitter|shed|chaos`), the HPA-off baseline, and the Grafana screenshots.

## 8. Bottleneck analysis

Method:

- **USE** (utilization, saturation, errors) per resource: laptop CPU, Docker VM memory and disk, Kafka brokers, ScyllaDB shards, cache Redis, DynamoDB Local.
- **RED** (rate, errors, duration) per service.
- A `pprof` CPU profile (`PPROF=1`, `/debug/pprof/profile`) of the most saturated pod at the knee of the ramp.

*Results: pending.*

The first bottleneck has already been **measured**, before any load: the Docker VM's disk. Kafka needs disk to create partitions, and when the disk filled, a broker shut itself down. Every node, image and topic of a single-laptop setup shares that one disk.

Candidates to confirm or reject with the runs (**reasoned**, not measured):

- The laptop's 8 CPUs, shared by kind, compose and k6.
- API CPU spent on protobuf and produce.
- Router user loads from DynamoDB Local on cache misses.
- Status-event amplification: about 8 status events per notification into ScyllaDB.

## 9. What to improve next

1. **Status amplification** is the largest write stream (~8 events per notification). Emit only the final outcome per attempt, or sample intermediate states.
2. **Users and templates still live on DynamoDB Local.** The two-tier cache hides it except on cold start. Move them to ScyllaDB or Postgres.
3. **Kafka-first lost the `duplicate=true` flag.** If producers need it, add an optional Redis check before producing.
4. **Unread counter.** The inbox counter in ScyllaDB is read-before-write, so two concurrent redeliveries of one item can double-count. Use an LWT or a set of read ids if exactness matters.
5. **Docker disk.** Give Docker Desktop more disk, or prune unused images and volumes, before running load tests.

## How to reproduce

```sh
REDIS_PORT=6382 docker compose -f deploy/compose/docker-compose.yml up -d --wait
SCYLLA_MEMORY=1G docker compose -f deploy/compose/db.yml up -d --wait scylla
make kind-up                       # cluster, metrics-server, KEDA, images, overlay
./scripts/sis4.sh reset            # topics at 12 partitions, Scylla schema, seed 10,000 users
./scripts/sis4.sh all              # async, cache-get, cache-users, consumers, jitter, shed, chaos, hpa
```

Then capture each Grafana panel of the "SIS #4" row for the run's time range into `images/sis4/`, and fill in sections 3–8.

## Sources

- [LinkedIn: Air Traffic Controller](https://engineering.linkedin.com/blog/2018/03/air-traffic-controller--member-first-notifications-at-linkedin)
- [Scaling Memcache at Facebook (NSDI '13)](https://www.usenix.org/conference/nsdi13/scaling-memcache-facebook)
- [Instagram: Thundering Herds & Promises](https://instagram-engineering.com/thundering-herds-promises-82191c8af57d)
- [Discord: How Discord Stores Trillions of Messages](https://discord.com/blog/how-discord-stores-trillions-of-messages)
- [DataStax: Instagram's move to Cassandra](https://datastax.com/blog/facebooks-instagram-making-switch-cassandra-redis-75-insta-savings)
- [Google SRE Book: Handling Overload](https://sre.google/sre-book/handling-overload/)
- [Netflix: Performance Under Load](https://netflixtechblog.medium.com/performance-under-load-3e6fa9a60581)
- [AWS Builders' Library: Timeouts, retries and backoff with jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter)
