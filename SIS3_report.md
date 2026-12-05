# SIS #3: database tuning (PostgreSQL vs ScyllaDB)

> **SIS #4 (scale-out and resilience):** Kafka-first write-behind, ScyllaDB hot store, two-tier caching with leases, load shedding, kind with HPA + KEDA. See [SIS4_report.md](SIS4_report.md).

**Task:** design the schema and indexes for the workload, analyse query plans with EXPLAIN ANALYZE, apply partitioning, read replicas and connection pooling, and submit a before/after benchmark with p95/p99 and an explanation of every gain.

> **Caveat: CPU quota throttling.** The databases were capped with Docker's `cpus: 2`, which is a CFS quota, not dedicated cores. During one 10 s unread run Postgres was throttled in **125 of 131** scheduler periods. An A/B on the same query with 2 pinned cores (`cpuset: "0,1"`) gave **908 → 1,545 req/s (+70%)**, p95 97 → 70 ms, p99 115–157 → 100 ms, and zero throttling. So the absolute p95/p99 values below are inflated, especially Postgres' (32+ backends burn the quota fastest; ScyllaDB runs only 2 reactor threads). Every before/after comparison was measured under the same conditions, so the direction and the causes of each gain stand, but cross-database tail comparisons are not reliable. `deploy/compose/db.yml` now uses `cpuset`. Rerunning `scripts/sis3.sh` gives unthrottled numbers.

Everything below was measured on 2026-11-28. Raw results, plans and screenshots are in the repo:

| What | Where |
|---|---|
| Raw benchmark results (one JSON line per run) | `loadtest/results/sis3-postgres.jsonl`, `sis3-scylla.jsonl`, `sis3-grpc.jsonl` |
| Before/after tables (medians of 3 runs) | `docs/sis3/results-postgres.md`, `docs/sis3/results-scylla.md` |
| EXPLAIN ANALYZE output, plain text and rendered | `docs/sis3/plans/pg-step0..3.txt/.html`, `docs/sis3/plans/scylla.txt/.html` |
| Screenshots (taken after each run finished) | `images/sis3/` |
| Full EXPLAIN ANALYZE output as screenshots (every plan of a step on one page) | `images/sis3/pg-step0-explain-full.png` … `pg-step3-explain-full.png`, `scylla-trace-full.png` |
| Schema for every step | `deploy/db/postgres/schema/00..03_*.sql`, `deploy/db/scylla/schema.cql` |
| Tools | `cmd/dbbench` (seed, step, run, explain, retention, report), `scripts/sis3.sh` |
| Correctness tests (idempotent replay, late lower rank ignored, both ScyllaDB modes) | `internal/store/postgres/postgres_test.go`, `internal/store/scylla/scylla_test.go` (run against the live stack) |

## 1. Choosing the databases

The workload is a notification service: about 23K notifications/s at peak, each producing one insert, about 8 status events, inbox reads and badge counts.

| Database | Why it is in the comparison | Evidence |
|---|---|---|
| **PostgreSQL 17** | The relational default. OneSignal, which sends about 5 billion pushes a day, describes PostgreSQL as a core part of its stack for nearly a decade (post "Lessons Learned From 5 Years of Scaling PostgreSQL"). | [OneSignal podcast](https://onesignal.com/podcasts/scaling-rust-to-5-billion-messages-daily), [Rust at OneSignal](https://onesignal.com/blog/rust-at-onesignal/) |
| **ScyllaDB 6.2** | The high-load choice from the Cassandra family. Airship moved device data off sharded Postgres to HBase and Cassandra; Lithium's notification feed ran on Cassandra; Discord moved trillions of messages from Cassandra to ScyllaDB (same CQL model, C++ shard-per-core engine). | [Airship](https://www.airship.com/blog/how-we-scaled-to-2.5-billion-mobile-notifications-during-us-election), [Lithium](https://www.slideshare.net/slideshow/cassandra-at-lithium/30645889), [Discord](https://discord.com/blog/how-discord-stores-trillions-of-messages) |
| DynamoDB (the service's dev store) | **Not benchmarked.** AWS says DynamoDB Local is for development and testing only and ignores throughput settings; it is built on SQLite, so its speed says nothing about DynamoDB. | [AWS: DynamoDB Local usage notes](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html), [DynamoDB Local runs on SQLite](https://dev.to/aws-heroes/amazon-dynamodb-local-running-nosql-on-sqlite-2n7j) |

## 2. Test setup and rules

- **Hardware:** one Apple M3 laptop, Docker. Every database gets the **same budget: 2 CPUs and 3 GB**. The two databases never run at the same time.
- **Data:** 2,000,000 notifications over 30 days, 200,000 users with a **Zipf skew** (the heaviest user owns 53,129 unread inbox rows, like real inboxes where a few users get most traffic), about 2.75 channel statuses per notification, 2M inbox rows. The newest 10% are "in flight" (QUEUED) so status events really write. Postgres and ScyllaDB get identical rows: the generator is deterministic.
- **Every Postgres step starts from the same snapshot:** `CREATE DATABASE nb_step TEMPLATE nb_seed`, then schema files 01..N. One change per step, so every gain has one cause.
- **Postgres config is fixed for all steps** (shared_buffers 768MB, SSD cost settings). Config tuning is not a rubric item, so holding it constant isolates the schema, index, partition, pool and replica effects.
- **Benchmark:** closed loop, 32 workers, 2 s warm-up, 10 s measured, **3 repetitions**, median reported with min–max. Operations call the same store code a production adapter would (`internal/store/postgres`, `internal/store/scylla`).
- **What is measured per run:** throughput, p50/p95/p99 latency, WAL bytes per operation, the share of HOT (heap-only) updates, database CPU, and replica lag.
- **Grafana:** the "SIS #3: database tuning" row shows every run live, with an annotation per run.

## 3. The workload and its queries

| Operation | Share of traffic | Query |
|---|---|---|
| Create | 1 per notification | insert notification + idempotency key (one statement, CTE) |
| Status event | ~8 per notification | rank-conditional update: only move a channel status forward |
| Inbox page | ~2 per notification | a user's 20 newest items |
| Unread badge | per app open | count of a user's unread items |
| Get | ~1 per notification | notification with all channel statuses |
| Sweeper | background | notifications stuck in SENT for over an hour |
| Retention | daily | remove data older than 30 days |

---

## 4. PostgreSQL tuning ladder

### Summary: before vs after (median of 3 runs, 32 workers)

| Operation | Step 0 baseline | Best step | Change |
|---|---|---|---|
| Inbox page | 7 req/s, p95 6,668 ms, p99 7,164 ms | **14,490 req/s, p95 3.3 ms, p99 40.7 ms** (step 2) | ~2,000× throughput, p99 −99.4% |
| Unread badge | 7 req/s, p95 6,402 ms, p99 6,892 ms | **3,734 req/s, p95 71.4 ms, p99 78.4 ms** (step 1) | ~530× throughput |
| Status event (first run on a fresh clone) | 11,555 req/s, 1,031 B WAL per update | **19,127 req/s, 183 B WAL per update** (step 2) | +66% throughput, −82% WAL |
| Create | 13,843 req/s, p95 4.5 ms, p99 20.5 ms | **15,281 req/s, p95 3.6 ms, p99 15.9 ms** (step 2) | +10%, p99 −23% |
| Retention (1 day, same 243,442 rows) | DELETE (step 2): 0.571 s, 49.7 MB WAL | **DROP partition: 0.051 s, 0.3 MB WAL** (step 3) | 11× faster, −99.4% WAL |
| 400 clients, mixed | direct: ~500 ops/s, p99 1.5–13.5 s | **PgBouncer: ~6,770 ops/s, p99 132–158 ms** (step 4) | 13.6× throughput |
| Mixed with reads | primary only: ~5,680 ops/s, write p99 ~83 ms | **reads on replica: ~9,120 ops/s, write p99 ~22 ms** (step 5) | +61% throughput, write p99 −73% |

![p99 per run across steps 0 to 3](images/sis3/pg-ladder-p99-per-run.png)
*Grafana, p99 latency per run (log scale), steps 0 to 3. Each yellow marker is the start of one run.*

![Throughput per run across steps 0 to 3](images/sis3/pg-ladder-throughput-per-run.png)

### Step 0: baseline (naive schema)

**What it is:** a direct port of the DynamoDB model (`00_baseline.sql`): one wide row per notification, per-channel status in a `jsonb` map, only primary keys. This is what a first version usually looks like, not a strawman.

**EXPLAIN ANALYZE** (`docs/sis3/plans/pg-step0.txt`):

![Step 0 EXPLAIN summary](images/sis3/pg-step0-explain-summary.png)

| Query | Plan | Time |
|---|---|---|
| Inbox page (heaviest user) | **Parallel Seq Scan** on inbox, 45,930 buffers read from disk, Gather Merge + sort | 117.7 ms |
| Unread badge | **Parallel Seq Scan** on inbox | 86.8 ms |
| Sweeper | **Parallel Seq Scan** on notifications | 435.4 ms |
| Count one day | **Parallel Seq Scan** on notifications | 236.7 ms |
| Get, status, create | Index Scan on the primary key | 0.03–0.04 ms |

**What the plan tells us to improve:** every query that filters on something other than the primary key reads the whole table (2M rows). Under load these scans compete for 2 CPUs, which is why the inbox and unread badge manage only 7 req/s with p99 around 7 seconds. Indexes are needed on exactly the columns these queries filter and sort by.

### Step 1: indexes designed from the queries

**What changed** (`01_indexes.sql`):

| Index | For which query | Why this shape |
|---|---|---|
| `inbox (user_id, created_at DESC, id DESC)` | inbox page | equality on user, then the order of the result, so the scan stops after 20 rows; `id` makes cursor paging stable |
| `inbox (user_id) WHERE NOT read` | unread badge | partial index: holds only unread rows, so it shrinks as users read |
| `notifications (created_at) WHERE status = 'SENT'` | sweeper | partial index over a rare state (about 6% of rows) |
| `created_at` on notifications, inbox, idempotency | retention | find old rows without a scan |

**EXPLAIN ANALYZE after** (`pg-step1.txt`):

![Step 1 EXPLAIN summary](images/sis3/pg-step1-explain-summary.png)

| Query | Before (step 0) | After (step 1) | Why |
|---|---|---|---|
| Inbox page | Seq Scan, 117.7 ms | **Index Scan, 0.021 ms** | reads 20 index entries in order instead of 2M rows plus a sort |
| Unread badge | Seq Scan, 86.8 ms | **Index Only Scan, 3.66 ms**, 0 heap fetches | the partial index answers the count alone |
| Sweeper | Seq Scan, 435 ms | **Index Scan, 0.88 ms** | the partial index holds only SENT rows |
| Count one day | Seq Scan, 237 ms | **Index Only Scan, 5.0 ms** | |

**Benchmark before → after (step 0 → step 1):**

| Operation | req/s | p95 | p99 |
|---|---|---|---|
| Inbox page | 7 → **13,600** | 6,668 → **3.7 ms** | 7,164 → **40.6 ms** |
| Unread badge | 7 → **3,734** | 6,402 → **71.4 ms** | 6,892 → **78.4 ms** |
| Retention DELETE (1 day) | 2.98 s → **0.37 s** | | WAL 73.6 → 43.3 MB |
| Status, create, get | unchanged within noise | | |

**Explanation of the gain:** the scans disappear, so the CPU that was spent reading 2M rows per request is free. Writes did not get slower at this scale: the new indexes do not cover the `jsonb` column that status events change, so those updates stay HOT (77% HOT updates in both steps).

**What EXPLAIN tells us to improve next:** the unread badge is still the slowest read. Its plan shows `Index Only Scan ... rows=53129`: for the heaviest user every badge request walks 53,129 index entries. An index cannot make counting cheaper than the count; the fix is a counter maintained on write (see section 7). The status write path is the next target: it rewrites a wide row for every channel event.

### Step 2: schema for the write path

**What changed** (`02_write_path.sql`): per-channel status moves from the `jsonb` map into a narrow table `notification_channels (notification_id, channel, status, rank, detail)` with **fillfactor 80**. A status event becomes an upsert with `WHERE c.rank < EXCLUDED.rank`.

**Why:** about 8 status events arrive per notification, most of them per channel. Updating one key inside a `jsonb` column makes Postgres write a new version of the whole wide row (data, channels, the whole map). A narrow row makes each event a small write. Fillfactor 80 leaves 20% free space on every page so the new row version fits on the same page: a **HOT update**, which skips updating the indexes.

**EXPLAIN ANALYZE** (`pg-step2.txt`):

![Step 2 EXPLAIN summary](images/sis3/pg-step2-explain-summary.png)

**Benchmark before → after (step 1 → step 2).** Status runs are compared on their **first repetition**, because each fresh clone has about 550k in-flight channel rows: later repetitions increasingly hit rows that already advanced, which turns updates into cheap rank-rejected no-ops (step 1 WAL per update falls 1,500 → 292 → 220 B over reps 1–3, while step 2 stays at 183/192/144 B).

| Operation | req/s | p95 | p99 | WAL per op | HOT updates |
|---|---|---|---|---|---|
| Status event, rep 1 | 11,624 → **19,127** (+65%) | | | 1,500 → **183 B** (−88%) | 15% → **100%** |
| Status event, median of 3 | 13,422 → **19,127** (+42%) | 4.05 → **2.50 ms** | 29.0 → **13.1 ms** | 292 → **183 B** | 77% → **100%** |
| Create | 13,280 → **15,281** | 4.42 → **3.63 ms** | 22.1 → **15.9 ms** | | |
| Get | 22,123 → 15,749 (**−29%**) | 1.96 → 2.57 ms | 25.1 → 44.2 ms | | |

**Explanation of the gain:** a status event now updates a small row in a narrow table instead of a new version of the wide notification row (481 bytes wide in the step 0 plan), and with free space on every page all of them are HOT, so no index entries are written. On first touch that is 88% less WAL per event, which is also less to replicate and to fsync.

**The cost:** Get now joins the channel table (one more index lookup), so it is 29% slower. That is the right trade for this workload: status events are about 8× more frequent than Gets.

### Step 3: daily range partitioning

**What changed** (`03_partitioning.sql`): notifications, channel rows and the inbox are partitioned by day on `created_at` (38 partitions each). Postgres requires the partition key in every primary key, so the keys become `(id, created_at)`.

**The design trick:** the service's ids are UUIDv7, which embed the creation time. `created_at` is set to exactly that time, so any lookup by id can compute its partition from the id itself (the same idea as Discord's Snowflake ids). The idempotency table stays unpartitioned: it needs a global unique key and only holds 24 hours.

**EXPLAIN ANALYZE** (`pg-step3.txt`):

![Step 3 EXPLAIN summary](images/sis3/pg-step3-explain-summary.png)

**A bug found with EXPLAIN (step 3a):** the first version of Get filtered the channel subquery with `c.created_at = n.created_at`. The plan showed a **Seq Scan on a channel partition** (0.532 ms), because pruning could only happen at run time, row by row. Changing it to the known parameter `c.created_at = $2` lets the planner prune at plan time: an Index Scan on exactly one partition of each table (0.040 ms).

| Get variant | req/s | p95 | p99 | EXPLAIN |
|---|---|---|---|---|
| Before the fix (3a, run-time pruning) | 1,509 | 82.6 ms | 94.9 ms | Seq Scan on partition, 0.532 ms |
| After the fix (plan-time pruning) | **8,581** (5.7×) | **5.8 ms** | **65.6 ms** | Index Scan on 1 partition, 0.040 ms |

**Benchmark before → after (step 2 → step 3):**

| Operation | req/s | p95 | p99 |
|---|---|---|---|
| **Retention, 1 day** | DELETE 0.571 s, **49.7 MB WAL** → DROP **0.051 s, 0.3 MB WAL** | | |
| Status event | 19,127 → 16,484 | 2.50 → 3.01 ms | 13.1 → 21.4 ms |
| Create | 15,281 → 14,083 | 3.63 → 4.24 ms | 15.9 → 16.8 ms |
| Get | 15,749 → 8,581 (not root-caused, see below) | 2.57 → 5.78 ms | 44.2 → 65.6 ms |
| Inbox page | 14,490 → **3,050** | 3.33 → 71.7 ms | 40.7 → 81.3 ms |
| Unread badge | 3,656 → **800** | 72.1 → 102.3 ms | 81.1 → 190.5 ms |

**Explanation, honestly:** partitioning is not a speed feature here, it is a **data lifecycle** feature. Removing a day of 243,442 rows becomes dropping three files: 11× faster and 99.4% less WAL (the replica does not have to replay 50 MB of deletes, and no VACUUM is needed afterwards). The price is paid by queries that do not filter on the partition key: the inbox and unread queries must probe all 38 partitions. The plan shows this: `Merge Append` over 38 index scans for the inbox (1.04 ms vs 0.021 ms) and Seq Scans on small partitions for the unread count (20.2 ms vs 3.7 ms).

**Get is slower even after the pruning fix, and this was not root-caused.** Its plan takes 0.040 ms on one partition, so the extra cost is outside execution. Likely candidates, not measured at full scale: planning and locking 38 partitions of two tables per call, and generic plans for prepared statements (a 20k-row test with 4 workers showed no plan-cache effect, but that cannot show contention at 32 workers). The next measurement is a `-c 32` run with `plan_cache_mode=force_custom_plan` while sampling `pg_stat_activity.wait_event`.

**What to improve next (from these plans):**
1. Bound inbox queries by time (`created_at > now() - interval '7 days'`, with a fallback), so pruning skips old partitions; most users only look at recent items.
2. Use fewer, larger partitions for the inbox (weekly), or partition it by `hash(user_id)` instead, since its main query filters by user.
3. Replace the unread count with a counter (section 7).

### Step 4: connection pooling (PgBouncer)

**What changed:** 400 clients (for example 20 API pods with 20 connections each) connect either **directly** to Postgres (400 backends) or through **PgBouncer in transaction mode** with 20 server connections. Traffic is the realistic mix: per notification, 1 create, 8 status events, 2 inbox reads, 1 get. Schema: step 3.

![Connections: direct vs PgBouncer](images/sis3/pg-step4-connections.png)
*Direct runs push Postgres to 392 active backends; through PgBouncer it stays at about 20.*

![p99 during the pooling runs](images/sis3/pg-step4-p99.png)

| Operation | Direct, 400 connections | PgBouncer, 400 clients → 20 connections |
|---|---|---|
| Create | 40 req/s, p95 1,360 ms, p99 1,700 ms | **566 req/s, p95 97 ms, p99 158 ms** |
| Status | 337 req/s, p95 691 ms, p99 1,457 ms | **4,505 req/s, p95 94 ms, p99 132 ms** |
| Inbox | 82 req/s, p95 12,582 ms, p99 13,509 ms | **1,140 req/s, p95 94 ms, p99 148 ms** |
| Get | 37 req/s, p95 856 ms, p99 7,106 ms | **558 req/s, p95 94 ms, p99 155 ms** |
| **Total** | **~500 ops/s** | **~6,770 ops/s (13.6×)** |

**Explanation of the gain** (mechanism reasoned, the numbers measured): Postgres runs one OS process per connection. With 400 active processes on 2 CPUs, the CPU spends its time switching between them, and they contend for shared locks and buffers; each request waits behind 399 others. PgBouncer keeps only 20 queries running (about 10 per CPU) and queues the rest in its own lightweight event loop, so each query runs fast and the queue drains quickly. PgBouncer itself used about half a CPU. pgx's prepared statements work through PgBouncer 1.26 in transaction mode (`max_prepared_statements=200`).

### Step 5: read replica

**What changed:** the streaming replica (asynchronous, hot standby) takes the inbox and Get reads; writes stay on the primary. 64 workers, same mix as step 4. Reads right after a write are not routed to the replica.

![Transactions per second: primary vs replica](images/sis3/pg-step5-tps-primary-vs-replica.png)
![p99 during the replica runs](images/sis3/pg-step5-p99.png)
![Replication lag](images/sis3/pg-step5-replication-lag.png)

| Operation | Reads on primary | Reads on replica |
|---|---|---|
| Create | 464 req/s, p95 67.7 ms, p99 84.2 ms | **764 req/s, p95 11.9 ms, p99 22.5 ms** |
| Status | 3,811 req/s, p95 67.1 ms, p99 82.8 ms | **6,068 req/s, p95 11.2 ms, p99 22.4 ms** |
| Inbox | 947 req/s, p95 48.8 ms, p99 77.4 ms | **1,530 req/s**, p95 56.2 ms, p99 85.7 ms |
| Get | 460 req/s, p95 42.0 ms, p99 103.5 ms | **759 req/s**, p95 49.2 ms, p99 78.6 ms |
| **Total** | **~5,680 ops/s** | **~9,120 ops/s (+61%)** |
| CPU | primary 170%, replica 12% | primary 154%, replica 200% |
| Replica lag | | p50 9–24 ms, max 0.4–0.8 s |

**Explanation of the gain:** the primary was CPU-bound. Moving reads to a second machine gives the writes the primary's CPU back, so write p95 drops from 67 ms to 12 ms. Read latency stays about the same because the replica is now the CPU-bound one (200%), but total throughput rises 61%.

**The cost:** the replica is up to 0.8 s behind, so a user could briefly not see a notification that was just created. Reads that must see their own writes stay on the primary.

### Synchronous commit check

To compare fairly with ScyllaDB (whose commit log is synced periodically by default, not on every write), step 3 also ran with `synchronous_commit=off`: p50 dropped (create 1.62 → 1.17 ms) but throughput did not rise and p99 got worse (16.8 → 46.1 ms). On this setup the bottleneck is CPU, not fsync, so durability was kept on.

---

## 5. ScyllaDB: before and after tuning

**Data model** (`deploy/db/scylla/schema.cql`): one table per query, because Cassandra-family stores only serve queries by partition key.

| Table | Partition key / clustering | Serves |
|---|---|---|
| `notifications` | `id` | Get |
| `notification_channels` | `notification_id` / `channel` | channel status (LWT version) |
| `notification_channels_ts` | same | channel status (timestamp version) |
| `inbox` | `user_id` / `created_at DESC` + TWCS + 30-day TTL | inbox page in one sequential read; retention without deletes |
| `inbox_unread` | `user_id`, counter | unread badge |
| `idempotency_keys` | `(producer, key)`, 24 h TTL | create |

**CQL tracing** is ScyllaDB's equivalent of EXPLAIN ANALYZE: it records every internal step with its elapsed time.

![ScyllaDB tracing summary](images/sis3/scylla-trace-summary.png)

| What was tuned | Before | After | How |
|---|---|---|---|
| **Status event** | LWT `IF rank < ?`: **8,082 req/s, p95 6.3 ms, p99 20.1 ms**; trace 10.8 ms | Timestamp ordering: **51,198 req/s, p95 1.9 ms, p99 2.2 ms**; trace 0.29 ms | LWT runs Paxos (several round trips, read before write). Instead every status write gets the timestamp `created_at + rank hours`, computed from the UUIDv7 id. Last-write-wins then keeps the highest rank without reading. It does not depend on any machine's clock and stays within ScyllaDB's 3-day future-timestamp guard. |
| **Unread badge** | Count the partition: **33 req/s, p95 2,480 ms, p99 3,075 ms**; trace 276.6 ms | Counter: **65,618 req/s, p95 0.58 ms, p99 1.3 ms**; trace 0.9 ms | Maintain the count on write instead of computing it on every read. Counters are not idempotent, so retries can over-count. |

![ScyllaDB p99 per run](images/sis3/scylla-p99-per-run.png)
![ScyllaDB throughput per run](images/sis3/scylla-throughput-per-run.png)

ScyllaDB used only 51–88% of its 200% CPU budget on the unread counter and timestamp status runs, so those two results are limited by the benchmark client and are lower bounds. Other ScyllaDB results (3 runs): create 6,128 req/s (p99 22.0 ms; it is an LWT on the idempotency key), get 17,757 req/s (p99 5.5 ms; two partitions read), inbox 30,950 req/s (p99 3.4 ms).

![ScyllaDB shard utilization](images/sis3/scylla-shard-utilization.png)
![ScyllaDB coordinator latency](images/sis3/scylla-coordinator-p99.png)

## 6. PostgreSQL vs ScyllaDB

Same data, same 2 CPU / 3 GB budget, 32 workers, medians of 3 runs. The first column is the one deployable final configuration (step 3, everything applied); the second is the best step per operation, to show what each change can reach. Step 3 is slower than step 2 on inbox, unread and Get (section 4). Because of the CPU quota caveat, compare throughput here, not tails.

| Operation | PostgreSQL final config (step 3) | PostgreSQL best step | ScyllaDB (tuned) | Winner vs final config |
|---|---|---|---|---|
| Status event | 16,484 req/s | 19,127 (step 2) | **51,198 req/s** (timestamp) | ScyllaDB 3.1× |
| Inbox page | 3,050 req/s | 14,490 (step 2) | **30,950 req/s** | ScyllaDB 10× |
| Unread badge | 800 req/s | 3,734 (step 1, index) | **65,618 req/s** (counter) | ScyllaDB (different design, see section 7) |
| Get | 8,581 req/s | 22,734 (step 0) | **17,757 req/s** | ScyllaDB 2.1× (over gRPC 33,152 vs 6,483) |
| Create (with idempotency) | **14,083 req/s** | 15,281 (step 2) | 6,128 req/s (LWT) | **PostgreSQL 2.3×** |
| Retention | DROP partition: 0.05 s | | TTL + TWCS: no work at all | ScyllaDB |
| Ad-hoc queries (sweeper) | partial index, 0.35 ms | | needs its own table, or a full scan (`ALLOW FILTERING`, 76.6 ms traced) | PostgreSQL |

**What this means:**
- ScyllaDB wins every operation that maps to "write a row" or "read one partition", which is most of a notification service's traffic (status events, inboxes). Its lower tails here are partly the CPU quota caveat, so only throughput is compared.
- PostgreSQL wins where a **transaction or uniqueness check** is needed (create with idempotency is one atomic statement in Postgres, but a Paxos round in ScyllaDB), and where queries are not known in advance (sweepers, reports).
- **Caveats:** one node each, so ScyllaDB's main strength (linear scale-out across nodes) and Postgres' main weakness (single-writer primary) are not shown. Docker's port mapping on macOS disables ScyllaDB's shard-aware driver routing, a small handicap for ScyllaDB.

## 7. What to improve next

1. **Rerun with pinned cores** (`cpuset`, already in `deploy/compose/db.yml`) to get unthrottled p95/p99 for both databases.
2. **Unread counter in Postgres.** Every badge walks up to 53,129 index entries for heavy users. Keep `unread_count` per user, updated in the same transaction as inbox inserts and mark-read. ScyllaDB's counter version is 18× faster than Postgres' best index version.
3. **Time-bounded inbox queries** (or weekly partitions, or hash partitioning by user) to remove the 38-partition `Merge Append` cost seen in step 3.
4. **Combine pooling and replica.** Put a PgBouncer in front of the replica too, and route reads by consistency need.
5. **Hybrid storage, as the measurements suggest:** keep creates and idempotency in PostgreSQL (transactions, uniqueness), and move status events and inboxes, which are the bulk of writes and reads, to a wide-column store with timestamp-ordered writes and TTL.
6. Root-cause the step 3 Get regression (section 4), then run the same benchmark on a 3-node ScyllaDB cluster and with a Postgres replica per AZ to measure scale-out, which one laptop cannot show.

## 8. End-to-end through the gRPC API

The same stores behind the real gRPC `NotificationService` (`cmd/protobench server -store postgres|scylla`): request decoding, validation, auth and the store call, 64 clients over 4 gRPC connections, 3 runs each. Every run verified that the number stored equals the number acknowledged. Postgres uses the step 3 schema.

| Over gRPC | PostgreSQL | ScyllaDB |
|---|---|---|
| Create | **10,019 req/s**, p95 11.6 ms, p99 42.0 ms | 6,196 req/s, p95 21.3 ms, p99 31.4 ms |
| Get | 6,483 req/s, p95 56.4 ms, p99 71.1 ms | **33,152 req/s, p95 3.0 ms, p99 4.7 ms** |

![Client-observed p99 over gRPC](images/sis3/grpc-e2e-client-p99.png)
*Client-observed p99 over gRPC. Until about 11:13 the API is backed by PostgreSQL (Get p99 75–90 ms), after that by ScyllaDB (Get p99 about 5 ms).*

The result matches the database-level benchmark: PostgreSQL is faster for idempotent creates (one transactional statement versus a Paxos round), and ScyllaDB is about 5× faster for reads with a much tighter tail. Get over gRPC reads recently created notifications, which are still in ScyllaDB's memtable and cache, so it is faster here than in the database-level run, which read from the whole 2M-row history. Raw results: `docs/sis3/results-grpc.md`.
