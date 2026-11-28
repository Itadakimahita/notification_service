Notification Platform
A high-load notification service: push, email, SMS and in-app messages, sent immediately or scheduled, with user preferences, templates, retries, a dead-letter queue, bulk campaigns and delivery tracking. Written in Go on Kafka, DynamoDB and Redis.

Design target: 100M daily active users, 200M notifications per day (2.3K/s average, 23K/s peak), enqueue p95 under 100 ms, durable acceptance and at-least-once delivery.

ScyllaDB tuning: before vs after (SIS #3)
ScyllaDB is the high-load store compared with PostgreSQL in the SIS #3 database study. The same 2M-notification dataset was used, with 32 workers and medians of 3 runs. Full report: docs/sis3-database-tuning.md.

What was tuned	Before tuning	After tuning	p95 change	p99 change	Throughput
Status event (rank-conditional update)	LWT IF rank < ?: p95 6.3 ms, p99 20.1 ms	Timestamp ordering: p95 1.9 ms, p99 2.2 ms	−69%	−89%	8,082 → 51,198 req/s (6.3×)
Unread badge	Count the inbox partition: p95 2,480 ms, p99 3,075 ms	Counter table: p95 0.58 ms, p99 1.3 ms	−99.98%	−99.96%	33 → 65,618 req/s
How it was tuned:

Status event. LWT runs Paxos: several round trips and a read before every write. The tuned version writes blindly with the timestamp created_at + rank hours, computed from the notification's UUIDv7 id. Last-write-wins then keeps the highest rank, so a late SENT can never overwrite DELIVERED (internal/store/scylla/scylla_test.go), and no read or clock is involved.
Unread badge. Instead of counting the user's inbox partition on every app open, a counter is updated when items arrive or are read, so the read is one point lookup.
ScyllaDB p95 per run: before vs after p95 per run (log scale), 3 repetitions. unread scan (before) at about 2–3 s against unread at about 0.7 ms; status lwt (before) at 5–17 ms against status timestamp (after) at about 2 ms.

ScyllaDB p99 per run: before vs after p99 per run (log scale). unread scan (before) 2.3–4.7 s against unread about 1.6 ms; status lwt (before) 23–35 ms against status timestamp (after) about 2.6 ms.

Measured with Docker CPU quotas, which throttled the databases and inflated absolute tails (see the caveat in the report); the before/after direction and size come from the same conditions.

Read	For
This file	How it works, with diagrams. How to run it
docs/decisions/	One file per design choice: why it was chosen and why it is better
docs/observability.md	Metrics catalogue, the Grafana dashboard, p50/p95/p99, alerts, traces
docs/benchmarks.md	Measured results and what was not measured
docs/sis3-database-tuning.md	SIS #3: PostgreSQL tuning ladder and ScyllaDB, EXPLAIN ANALYZE, before/after p95/p99
docs/kubernetes.md	Cluster manifests and scaling
docs/architecture.md	The original design plan
docs/defense.md	How to run it, the demo script, what to say and what to avoid claiming
The diagrams below use Mermaid and render on GitHub and in most editors.

1793419684751

1. The system at a glance
Every arrow between boxes is either an HTTP call, a Kafka topic (rounded boxes) or a DynamoDB table (cylinders). Services never call each other directly except to providers.

Accept path: durable, fast

POST /v1/notifications

one transaction:
notification + idempotency key

Streams

preferences, caps

delayed or quiet hours

failure

exhausted

webhook

same accept path

Producers
(apps, backends)

api

DynamoDB

relay

notifications.requested

router

Redis

schedule table

scheduler

dispatch.push.high / low

dispatch.email.high / low

dispatch.sms.high / low

dispatch.inapp.high / low

worker push

worker email

worker sms

worker inapp

FCM / APNs

SMTP / SES

SMS provider

inbox table

retry tiers

DLQ

status

notifications.status

inapp gateway
(WebSocket)

User device

campaign runner

S3 audience CSV





Why it is shaped this way: acceptance only needs DynamoDB, so the API stays fast and keeps working when Kafka or a provider is down. Everything after that is asynchronous and each stage can scale, fail and recover on its own. Details: 004 outbox, 005 router and topics.

2. Life of one notification
status service
Provider
worker
router
Kafka
relay
DynamoDB
api
Producer
status service
Provider
worker
router
Kafka
relay
DynamoDB
api
Producer
Done in milliseconds. Nothing below is on the request path.
POST /v1/notifications (Idempotency-Key)
1
validate, authenticate, rate limit
2
transaction: idempotency key + notification
3
committed
4
202 Accepted (notification_id)
5
Streams: new notification
6
publish to notifications.requested
7
save checkpoint
8
consume request
9
expiry, opt-out, quiet hours, caps
10
render template, pick devices or address
11
publish to dispatch.channel.priority
12
status ROUTED and QUEUED
13
consume dispatch message
14
claim in Redis, take rate-limit token
15
send
16
accepted
17
status SENT
18
webhook delivered
19
status DELIVERED
20
consume status events
21
update only if rank is higher
22




A producer sees only steps 1 to 6. A notification's current state is read with GET /v1/notifications/{id}, which shows overall and per-channel status.

3. The transactional outbox (no lost notifications)
Publishing to Kafka from the API would be a dual write: a crash between the database write and the publish loses or orphans a notification. Instead the API writes once, and a relay reads the database's own change stream.

Kafka
relay B
relay A
lease table
DynamoDB Stream
DynamoDB table
api
Kafka
relay B
relay A
lease table
DynamoDB Stream
DynamoDB table
api
Crash before this line means the batch is republished.
Consumers de-duplicate, so that is safe.
put notification (atomic with idempotency key)
insert record
acquire lease for shard 1
acquire lease for shard 2
read shard 1 from checkpoint
publish batch (acks from all replicas)
acknowledged
save checkpoint and renew lease
relay A dies, lease expires
take over shard 1 from last checkpoint




Several relays share the work by shard. Parent shards are finished before their children start. See 004.

4. What the router decides
The router applies policy once so workers can stay simple. Each channel is decided independently.

yes

no

yes

no

no

yes

yes

no

yes

no

no

yes

yes

no

no

yes

Request from Kafka

Expired?

status EXPIRED, stop

send_at in the future
and not already released?

store in schedule table
status SCHEDULED, stop

User known?

status SUPPRESSED
unknown user, stop

For each requested channel
(default: push, inapp, email)

Opted out
for this category?

SUPPRESSED: opted out

Marketing and inside
quiet hours?

defer this channel to end of window
SCHEDULED

Has a device, email
or phone number?

SUPPRESSED: no target

Channel is ready

Marketing and daily
cap reached?

SUPPRESSED: frequency cap

Template found
and renders?

FAILED with reason

Publish to dispatch.channel.priority
status QUEUED





Transactional messages (codes, receipts) skip the quiet-hours and cap checks and use the high-priority lane. See 016.

5. What a worker does, and how failures are handled
yes

no

already sent

another worker mid-send

claimed

timed out

yes

no

success

token invalid

permanent 4xx

transient 5xx / 429 / timeout

yes

no

Dispatch message

Expired?

status EXPIRED

Claim send slot in Redis

skip (duplicate)

retry in 5 s

Wait for rate-limit token
(separate high and low shares)

release claim, retry in 5 s

Circuit breaker open?

release claim, park in 30 s tier
(no attempt used)

Call provider

mark sent, status SENT

status FAILED, deactivate device

status FAILED, no retry

Attempts left?

release claim, publish to retry tier

publish to DLQ, status FAILED





The retry tiers are separate topics, so a failing message never blocks the partition it came from:

fail 1

fail 2

fail 3

fail 4

fail 5

ok

ok

ok

ok

ok

dlqctl replay

main lane

retry 5s

retry 30s

retry 5m

retry 30m

DLQ

sent





See 006 and 007.

6. Status of a notification
Each channel has its own status. A status only moves to a higher rank, so late or duplicate events cannot move it backwards.

API stored it

send_at or quiet hours

released by scheduler

router published

opt-out, cap, no target

expires_at passed

provider accepted

permanent error or retries exhausted

expired before send

provider webhook

replayed from DLQ

ACCEPTED

SCHEDULED

QUEUED

SUPPRESSED

EXPIRED

SENT

FAILED

DELIVERED





SENT is final for email, because SMTP gives no delivery receipt. In-app is marked DELIVERED when stored. See 010.

7. Scheduling
Delayed notifications are stored by due time in sharded one-minute buckets, so a burst at 09:00 spreads over many partitions instead of one.

16 shards per minute

due time, notification id

every second:
checkpoint to now

due items

then delete

router

schedule table
key: minute#shard
sort: exact due time

bucket 12:00 shard 0

bucket 12:00 shard 1

... shard 15

scheduler A
(owns shards by lease)

scheduler B

notifications.requested
marked released





After downtime a scheduler resumes from its saved checkpoint and replays every missed minute. See 009.

8. Bulk campaigns
relay and pipeline
DynamoDB
campaign runner
Object storage
api
Producer
relay and pipeline
DynamoDB
campaign runner
Object storage
api
Producer
loop
[every chunk (about half a second
of work)]
A crash replays at most one chunk.
Idempotency keys turn the replay into no-ops.
POST /v1/campaigns
campaign id and presigned upload URL
PUT audience.csv (direct, not through the API)
POST /v1/campaigns/{id}/start
read next lines from saved byte offset
create one notification per row
(idempotency key = user id)
save offset and counters
re-read status (pause or cancel?)
normal outbox path, low-priority lane




See 012.

9. In-app messages and live push
User device
gateway node 2
gateway node 1
Redis
inbox table
worker inapp
User device
gateway node 2
gateway node 1
Redis
inbox table
worker inapp
64 shards. A node subscribes only to
shards that have a connected user.
Pub/sub is fire and forget, so clients fetch the inbox on reconnect.
WebSocket connect (user_id)
subscribe to the shard of this user
store message (durable history)
publish to the user's shard channel
message
push over the socket
nothing (not subscribed to that shard)
GET inbox after reconnecting




See 011.

10. Data model
DynamoDB tables (on-demand). Tables for users hold several kinds of item under one partition key so the router loads a user in a single query.

written in one transaction

receives

rendered for

delayed copies

in-app history

creates

NOTIFICATIONS

string

partition_key

notification id (UUIDv7)

string

user_id

string

template_id

string

category

transactional or marketing

string

priority

high or low

map

channel_status

per channel latest status

map

channel_rank

guards against going backwards

string

traceparent

trace context for the outbox hop

number

ttl

30 day retention

IDEMPOTENCY

string

partition_key

producer#key

string

notification_id

number

ttl

24 hours

USERS

string

partition_key

user id

string

sort_key

PROFILE or PREF#category#channel or DEVICE#id

TEMPLATES

string

partition_key

template id

string

sort_key

channel#locale#version

SCHEDULE

string

partition_key

minute#shard

string

sort_key

due time#notification#channels

INBOX

string

partition_key

user id

string

sort_key

created_at_notification

bool

read

LEASES

string

partition_key

relay#shard, scheduler#n, campaign#id

string

owner

string

checkpoint

CAMPAIGNS

string

partition_key

campaign id

string

status

DRAFT RUNNING PAUSED COMPLETED CANCELLED FAILED

number

offset

resume position in the CSV





11. Kafka topics
Messages are keyed by user_id, so one user's messages stay in order within a partition. Counts are partitions.

Failure handling, per channel

Dispatch lanes, one pair per channel

Pipeline

undecodable

status events

notifications.requested (48)

notifications.status (24)

dispatch.channel.high (48)

dispatch.channel.low (24)

retry.channel.5s / 30s / 5m / 30m (12 each)

dlq.channel (6)

dlq.router (6)





Channels are push, email, sms and inapp, which gives 31 topics in total. Consumers can scale up to the partition count and no further. See 002.

12. Observability
Every service

/metrics, /healthz, /readyz

traces (OTLP)

Kafka

lag exporter
consumer lag, DLQ depth

Prometheus

Grafana dashboard
44 panels, p50 p95 p99

Alert rules

Jaeger





One notification is one trace, carried across the DynamoDB Streams hop and every Kafka hop:

traceparent stored
on the record

header re-injected

api
notification.accept

relay
copies to Kafka header

router
router.route

worker
worker.send





Everything about metrics and alerts is in docs/observability.md.

13. Scaling and deployment
Fixed replicas, coordinate through DynamoDB leases

KEDA scales on consumer lag, up to the partition count

router
3 to 48

workers per channel
2 to 48

status
3 to 24

Load balancer

api
HPA on CPU, 3 to 50

relay x2

scheduler x2

campaign x2

DynamoDB

Kafka (MSK)

Redis (ElastiCache)





The Kubernetes manifests render and pass consistency tests but have not been applied to a cluster. See docs/kubernetes.md and 015.

Run it locally
Requires Go 1.26 and Docker.

make up        # Kafka (3 brokers), DynamoDB Local, Redis, Mailpit, S3Mock, Prometheus, Grafana, Jaeger
make migrate   # tables, topics, bucket
make run       # builds and starts all 13 processes, logs in .run/
curl -XPOST localhost:8081/v1/notifications -H 'Authorization: ApiKey demo-key' \
  -H 'Idempotency-Key: k1' -d '{"user_id":"u1","template_id":"welcome","category":"transactional","data":{"name":"Dias"}}'
make stop
make test      # unit and integration tests (integration tests skip without the compose stack)

Service	Ports (service / metrics)
api (REST / gRPC)	8081, 50051 / 9101
relay, router, scheduler	- / 9102, 9103, 9106
status (webhooks)	8082 / 9107
inapp (WebSocket)	8083 / 9108
workers push, email, inapp, sms	- / 9104, 9114, 9124, 9134
campaign, lagexporter, mockprovider	- / 9109, 9110, 9105 (provider 9200)
Tools: Grafana :3000, Prometheus :9090, Jaeger :16686, Mailpit :8025, Kafka UI :8090, DynamoDB admin :8001. Host ports 6380 (Redis) and 9300 (S3) are shifted from the defaults to avoid clashing with other local software.

Scripted demo: ./scripts/demo.sh help (see docs/defense.md). Other commands: make loadtest, make chaos, ./scripts/protobench.sh (REST vs gRPC benchmark), ./scripts/sis3.sh scylla|postgres|grpc (SIS #3 database tuning, report in docs/sis3-database-tuning.md), make images, make k8s-test, python3 scripts/gen_dashboard.py, python3 scripts/check_dashboard.py.

API
All routes need Authorization: ApiKey <key>.

Method and path	Purpose
POST /v1/notifications (Idempotency-Key header)	Accept one notification, returns 202
POST /v1/notifications/batch	Up to 1000, per-item results
GET /v1/notifications/{id}	Overall and per-channel status
PUT /v1/users/{id}, PUT /v1/users/{id}/preferences	Profile, per category and channel preferences with quiet hours
POST /v1/users/{id}/devices, DELETE .../devices/{device_id}	Push tokens
POST /v1/templates	New template version (per channel and locale)
GET /v1/users/{id}/inbox, POST .../inbox/{item}/read	In-app inbox
POST /v1/campaigns, GET/POST /v1/campaigns/{id}[/start,pause,resume,cancel]	Bulk campaigns, audience CSV uploaded to a presigned URL
POST /v1/webhooks/{provider} (status service, X-Webhook-Key)	Provider delivery callbacks
GET /v1/ws?user_id= (inapp service)	Live in-app messages
The ingestion calls are also served over gRPC on :50051 as notification.api.v1.NotificationService (CreateNotification, BatchCreateNotifications, GetNotification), with the API key in the authorization metadata. Contract: proto/notification/api/v1/notification_service.proto. REST and gRPC were benchmarked against each other: gRPC is faster and smaller under saturation, and REST is cheaper per request at normal load. See docs/benchmarks.md and ADR 017.

Grafana: REST vs gRPC

Grafana, REST phase (green) then gRPC phase (red) against one bench server. The request-rate panel shows the closed-loop create burst: REST peaks at about 119K req/s, gRPC at about 150K. This capture predates two dashboard fixes: the handler latency panels look flat because sub-millisecond handler time falls inside the lowest histogram bucket (the client-side latency and wire-bytes panels added since are the fair comparison), and the CPU-per-1k panel was missing the REST phase because of a query bug, now fixed. Re-run ./scripts/protobench.sh grafana to see the current row.

Code layout
cmd/<service>/              one binary per service (api serves REST and gRPC)
proto/notification/
  api/v1/                   public gRPC API contract
  v1/                       Kafka event contracts
gen/go/                     buf-generated code, do not edit (make proto: buf 1.47.2, protoc-gen-go 1.36.5, protoc-gen-go-grpc 1.5.1)
internal/
  domain/                   core types and enums
  ingest/                   accept, batch and get rules shared by both transports
  auth/                     API keys to producers, per-producer quota
  transport/rest/           chi handlers, JSON DTOs
  transport/grpcapi/        gRPC handlers and interceptors
  store/, relay/, router/, worker/, status/, ...   pipeline stages and adapters
deploy/                     compose, Prometheus, Grafana, Kubernetes

Not done, and what I would improve
Real providers are not implemented: push, SMS and email go to the mock provider and Mailpit. PII and device tokens are stored unencrypted. Kubernetes manifests were never applied to a cluster. The 23K/s peak, a 30 minute soak, a Redis restart and a campaign plus transactional mix were not tested (see the benchmark report for what was).

Recommended next steps, most valuable first:

Cut status event amplification. Each notification emits about 8 status events; at 23K/s that is roughly 180K events/s into DynamoDB, and it was the first thing to fall behind in testing. Drop the per-channel QUEUED event, coalesce in the worker, batch writes, or move the event stream to a store built for appends.
Remove the batch barrier in consumers. A batch waits for its slowest message before the next poll. Pipelining per partition would raise worker throughput without more pods.
Reconcile notifications stuck at SENT. If a provider callback never arrives, nothing ever marks the notification final. Add a sweeper that moves old SENT records to an explicit unknown state and alerts on the count.
Put user-scoped auth in front of inbox and WebSocket. They currently take a producer API key, which is fine server-to-server but must not reach mobile clients; issue short-lived per-user tokens.
Decide the failure policy for Redis. Dedupe and rate limiting both depend on it, so an outage halts sending (fail-closed). That is safe against duplicates but may be wrong for OTP traffic.
Idempotency keys expire after 24 hours. A campaign resumed after that can send again; extend the TTL for campaign keys.
Consumer scaling stops at the partition count (48 on the hot topics). Plan repartitioning before traffic nears that.
Add jitter to retry delays so that messages that failed together do not retry together.
