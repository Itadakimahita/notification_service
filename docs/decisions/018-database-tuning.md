# 018. Database choice and tuning for notification data

**Status:** proposed (benchmark study; the running service still uses DynamoDB)

## Context
SIS #3 asked for schema, indexes, EXPLAIN ANALYZE, partitioning, read replicas and pooling with before/after numbers. The service needs fast idempotent creates, about 8 rank-conditional status events per notification, per-user inbox reads and unread badges, and 30-day retention. DynamoDB Local cannot be used for performance numbers (AWS: development only, runs on SQLite).

## Decision
If the store moves off DynamoDB: keep creates and idempotency in PostgreSQL, and put status events and inboxes in a wide-column store (ScyllaDB), which the measurements favour for those access patterns. Within PostgreSQL, use query-driven indexes, a narrow per-channel status table with fillfactor 80, daily partitions keyed by the UUIDv7 creation time, PgBouncer in transaction mode, and a read replica for inbox and Get reads that tolerate up to about a second of lag.

## Why this is better
- **Measured** (`docs/sis3-database-tuning.md`, 3 runs per scenario, same 2 CPU / 3 GB per database):
  - Indexes took the inbox from 7 to 13,600 req/s.
  - The narrow status table gave +42% status throughput, −37% WAL per event and 100% HOT updates.
  - Partitioning cut retention from 0.57 s / 49.7 MB of WAL to 0.05 s / 0.3 MB.
  - PgBouncer gave 13.6× throughput at 400 clients.
  - The replica gave +61% throughput and −73% write p99.
- **ScyllaDB vs PostgreSQL (measured):**
  - ScyllaDB was 2.7× faster on status events and 2.1× on inbox reads, with p99 of 2–3 ms.
  - PostgreSQL was 2.5× faster on idempotent creates.
- **The UUIDv7 id carries the creation time.** That gives Postgres exact partition pruning and ScyllaDB clock-independent rank timestamps.

## What we give up
- Partitioning costs reads that do not filter on time: inbox throughput fell from 14,490 to 3,050 req/s with 38 daily partitions. The fix is time-bounded queries or larger partitions.
- Replica reads can be up to 0.8 s stale.
- Two databases to operate if the hybrid is adopted. ScyllaDB has no cross-table transactions, so a crash between claiming an idempotency key and writing the notification leaves a key without a row.
- One node each on a laptop: scale-out was not measured.

## Evidence
Measured: `docs/sis3-database-tuning.md`, `docs/sis3/results-*.md`, plans in `docs/sis3/plans/`, raw results in `loadtest/results/sis3-*.jsonl`, screenshots in `images/sis3/`.

## Revisit when
The service leaves DynamoDB, or a multi-node benchmark (3-node ScyllaDB, Postgres replica per AZ) is run.
