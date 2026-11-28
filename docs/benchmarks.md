# Benchmarks and chaos results

These numbers come from one developer laptop and say what this build does locally. They are not a capacity claim for production.

**Environment:** macOS arm64, 8 cores shared with desktop applications (system load average 8 to 17 during the runs). One instance of each service on the host. DynamoDB Local (in-memory), a 3-broker Kafka cluster and Redis run in the Docker VM, which used up to about 185% of a core. Tools: `cmd/loadgen` (open-loop arrival rate, latency percentiles, delivery verification) and `loadtest/chaos.sh`. A k6 script for larger setups is in `loadtest/k6/notify.js`.

## What was and was not run

| Planned | Status |
|---|---|
| Sustained load, accept path | Run at 500, 2000 and 4000 req/s |
| 23K/s burst | **Not run.** One laptop with DynamoDB Local cannot generate or absorb it |
| 30 minute soak | **Not run** |
| Campaign plus transactional mix | **Not run.** The campaign runner is covered by tests, and a 100 recipient campaign completed live against the S3Mock container |
| Provider at 50% errors and high latency | Run, passed |
| Kill a worker | Run, passed |
| Stop a Kafka broker | Run, passed |
| Redis restart | **Not run** |

## Accept path (API plus DynamoDB Local, downstream stopped)

Measures `POST /v1/notifications`: validate, idempotency check and notification write in one DynamoDB transaction.

| Target | Achieved | p50 | p95 | p99 | Failures |
|---|---|---|---|---|---|
| 500/s | 500/s | 1.3 ms | 16 ms | 129 ms | 0 |
| 2000/s | 2000/s | 0.6 ms | 114 ms | 434 ms | 0 |
| 4000/s | 3406/s | 405 ms | 3.4 s | 8.7 s | 1180 (95 HTTP 500, 1085 client timeouts) |

The p95 target of 100 ms holds comfortably at 500/s. At 2000/s one instance is right at the limit. At 4000/s it saturates, so the average load in the requirements (2.3K/s) is about one instance here, and the 23K/s peak needs horizontal API scaling plus real DynamoDB.

## Full stack at 500 req/s

Everything running and competing for the same CPU and the same DynamoDB Local: accept p50 430 ms, p95 1.5 s, 15,000 of 15,000 accepted. The server-side histogram showed the same latency, so it is contention and not client overhead. **The 100 ms target was not met in this configuration.**

Delivery check on 1,000 sampled notifications: 989 reached `DELIVERED` on both channels. The 11 others stayed at `SENT` because the mock provider fired its delivery callback once and ignored failures, losing about 0.7% of callbacks (the status service received 37,499 callbacks for 37,749 sends). The mock now retries with backoff like a real provider. Stage counters matched exactly (relay, router, push and in-app all at 37,749), so no message was lost in transport.

## Downstream drain (about 124,000 queued notifications)

- Relay plus router moved the whole backlog in roughly 20 seconds (several thousand events per second).
- Push worker: about 850 to 1,100 sends per second.
- In-app worker: about 170 per second, limited by inbox writes to DynamoDB Local.
- Status updates fell far behind: the status topic reached a lag of about 706,000 events. Each notification emits roughly 8 status events and a single DynamoDB Local applies only a few hundred updates per second.

## Chaos scenarios (push channel, 100 req/s for 20 s, 500 sampled for verification)

| Scenario | Accepted | Delivered | Unaccounted |
|---|---|---|---|
| Provider at 50% errors and 2 s latency | 2000 | 500 of 500 | 0 |
| `kill -9` of the push worker, restarted 5 s later | 2000 | 500 of 500 | 0 (provider saw 2004 sends for 2000 notifications) |
| Kafka broker stopped for 15 s | 2000 | 500 of 500 | 0 |

The 4 extra provider sends in the worker-crash run are the at-least-once window: a message sent just before the crash is redelivered after restart. The dedupe marker narrows this window but cannot close it.
During the broker outage the API was unaffected, because acceptance only needs DynamoDB. The outbox relay publishes once Kafka returns.

## Problems found while measuring

1. **Port clash.** Another container held `127.0.0.1:8080`, so about a third of requests to `localhost` got 404. The API now listens on 8081.
2. **Lost provider callbacks** in the mock (fixed, see above).
3. **Status event amplification.** About 8 events per notification at 23K/s would be roughly 180K status events per second. See the recommendations in the project notes.
4. **Batch barrier in consumers.** `ProcessBatches` waits for the slowest record of a batch before polling again, so one slow call stalls 199 others. Per-partition pipelining would raise worker throughput.
5. **DynamoDB Local degrades after large runs.** After roughly 140,000 notifications and about a million status events, the integration tests slowed from seconds to a minute and one timed out. Restarting the container (it is in-memory) restored normal timings, so reset it between load runs: `docker restart notif-dynamodb-1 && make migrate`.

## REST vs gRPC on the accept API

Both transports call the same `internal/ingest` service (validation, idempotency, store write) behind the same API-key auth and producer quota, so the only difference is the protocol: JSON over HTTP/1.1 (chi) versus protobuf over HTTP/2 (grpc-go). Measured with `cmd/protobench`, run by `scripts/protobench.sh`. Raw results: `loadtest/results/protobench-20261128.jsonl`.

**Setup.** One M3 laptop, 8 cores shared with desktop applications. Server and load client are separate processes with `GOMAXPROCS=4` each. The store is in memory (sharded, retention capped so GC cost stays flat), so the protocol is the dominant cost. A fresh server process for every run, protocol order alternated between repetitions, 2 s warm-up discarded, 10 s measured, 3 repetitions. Numbers are medians, with the min–max of the three runs in brackets. Every run checks that the server stored exactly as many notifications as the client counted successes, and that rate limiting did not trigger (the quota is raised for the benchmark).

- **Closed loop** (fixed number of callers, each sends the next request as soon as the previous returns) measures the throughput ceiling.
- **Open loop** (fixed arrival rate, latency measured from the intended send time) measures latency at realistic load without coordinated omission.
- The payload is a realistic `order_shipped` request: 3 channels and 5 data fields. Get returns the full notification with per-channel status.

**Decision rule, written before running.** A protocol wins a metric only if the medians differ by more than 10% and the ranges of the runs do not overlap. Otherwise it is a tie.

| Scenario | Metric | REST | gRPC | Result |
|---|---|---|---|---|
| Create, 1 caller | req/s | 22,753 (20,366–23,452) | 21,803 (20,391–22,267) | tie |
| | p50 / p99 | 0.040 / 0.110 ms | 0.042 / 0.115 ms | tie |
| | server CPU per request | 33.1 µs | 38.1 µs | REST 13% cheaper |
| Create, 64 callers | req/s | 112,874 (108,787–119,588) | 137,364 (130,950–148,551) | **gRPC +22%** |
| | p95 / p99 | 1.42 / 2.28 ms | 0.89 / 1.48 ms | **gRPC, 35% lower p99** |
| | server / client CPU per request | 26.9 / 26.0 µs | 18.1 / 13.9 µs | **gRPC 33% / 47% cheaper** |
| | same, gRPC with 4 connections | | 161,239 (156,614–162,629) | gRPC +43% |
| Get, 64 callers | req/s | 116,045 (66,779–124,795) | 142,695 (87,374–151,261) | tie by the rule (ranges overlap), but gRPC was ahead by 21–31% in each of the 3 paired runs* |
| | p95 / p99 | 1.41 / 2.37 ms | 0.83 / 1.26 ms | gRPC |
| Batch of 100, 16 callers | items/s | 553,740 (502,365–562,396) | 724,768 (660,976–729,882) | **gRPC +31%** |
| | p99 | 9.3 ms | 6.7 ms | **gRPC** |
| | server CPU per batch | 646 µs | 484 µs | **gRPC 25% cheaper** |
| Create at fixed 5,000/s | p50 / p99 | 0.074 / 0.221 ms | 0.073 / 0.222 ms | tie |
| | server / client CPU per request | 38.5 / 44.3 µs | 60.7 / 57.0 µs | **REST 37% / 22% cheaper** |
| Create at fixed 20,000/s | p50 / p99 | 0.056 / 9.1 ms (8.1–46.9) | 0.055 / 8.0 ms (2.4–24.9) | tie (tails dominated by host noise) |
| | server CPU per request | 34.9 µs | 49.0 µs | **REST 29% cheaper** |
| Create, 64 callers, store adds 1 ms | req/s | 55,116 (54,660–55,266) | 47,560 (47,362–48,140) | REST +16% with one gRPC connection |
| | same, gRPC with 4 connections | | 54,244 (53,971–54,691) | tie |

\* The third repetition of both Get runs was disturbed by other load on the host, which widened both ranges. In each paired repetition gRPC was ahead by 21–31%.

**Bytes on the wire per request** (both directions, measured at the TCP socket, including headers and framing):

| Call | REST | gRPC | Saving |
|---|---|---|---|
| Create | 621 B | 297–389 B | 37–52% |
| Get | 713 B | 367 B | 49% |
| Batch of 100 | 32,838 B | 23,592 B | 28% |

gRPC's bytes per request fall as concurrency rises. The likely reason (**reasoned**, not profiled) is that HPACK header compression and frame coalescing amortise better on a busy shared connection.

**Codec alone** (`go test -bench Codec ./cmd/protobench`, encode plus decode, one core):

| Payload | JSON | Protobuf |
|---|---|---|
| Create request | 3.2–3.6 µs, 254 B, 46 allocs | 2.2–2.4 µs, 190 B, 63 allocs |
| Get response | 5.6 µs, 465 B, 68 allocs | 3.6–3.8 µs, 311 B, 99 allocs |

Protobuf is about 1.5 times faster and 25–33% smaller, but allocates more objects because every map entry is decoded separately.

### What the numbers say

1. **Under saturation gRPC wins clearly.** It gives more throughput (+22% single requests, +31% batches), lower tail latency and less CPU per request on both sides (**measured**). The likely mechanism (**reasoned**, not profiled): HTTP/2 multiplexes many calls over one connection and batches frame writes, which amortises syscalls, while HTTP/1.1 needs one connection per in-flight request and one write per response.
2. **At light or moderate load REST is cheaper per request, and latency is the same.** At a fixed 5k/s or 20k/s, each gRPC call costs 29–37% more server CPU (**measured**). The likely reason (**reasoned**) is that there is nothing to amortise: every call pays for stream setup, HPACK and the hand-offs between gRPC's reader, handler and writer goroutines. Latency is identical, and both are far below the 100 ms target.
3. **One gRPC connection can become the bottleneck.** With a 1 ms store delay, a single connection lost 16% to REST. Four connections removed the gap. Large gRPC clients need a small connection pool, or several server replicas behind a load balancer that balances per call rather than per connection.
4. **The protocol is not this service's bottleneck.** The real accept path does one DynamoDB transaction per notification, and with DynamoDB Local one instance saturates at 2,000–3,400 req/s (see above). That is 30–50 times below either protocol's ceiling here. With the store's latency added, protocol overhead in the tens of microseconds disappears, as the 1 ms scenario shows: a tie once gRPC had a few connections.
5. **Bandwidth is the lasting gain.** gRPC sends 28–52% fewer bytes in every scenario. At 23K notifications/s that is roughly 7 MB/s less ingress, which matters for cross-zone or egress-priced traffic and for mobile or remote producers.

**One open issue.** REST had 113 failed requests in one of the three 20k/s runs, and none in the other two. The harness counts errors but does not record their cause, so this was not root-caused. Likely candidates are local ephemeral port or connection churn with 256 HTTP/1.1 connections.

The Grafana row "API protocols: REST vs gRPC" shows the same comparison live. Fill it with `./scripts/protobench.sh grafana`, which runs one server through a fixed-rate mix (create 5k/s, get 2k/s, batches 20/s) followed by a closed-loop create burst with 64 callers, first over REST and then over gRPC. The client panels (latency, wire bytes) are the fair comparison. The handler latency panels measure server time only, and REST's handler includes JSON decoding while gRPC's excludes protobuf decoding.

![Grafana: REST vs gRPC](../images/README/grafana-rest-vs-grpc.png)

*Grafana, REST phase (green) then gRPC phase (red) against one bench server. The request-rate panel shows the closed-loop create burst: REST peaks at about 119K req/s, gRPC at about 150K. This capture predates two dashboard fixes: the handler latency panels look flat because sub-millisecond handler time falls inside the lowest histogram bucket (the client-side latency and wire-bytes panels added since are the fair comparison), and the CPU-per-1k panel was missing the REST phase because of a query bug, now fixed. Re-run `./scripts/protobench.sh grafana` to see the current row.*
