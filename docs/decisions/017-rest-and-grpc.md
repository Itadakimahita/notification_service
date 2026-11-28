# 017. REST for the public API, gRPC alongside it for high-volume producers

**Status:** accepted

## Context
Producers submit notifications through `POST /v1/notifications` (JSON). A gRPC transport was built to see whether it should replace or join REST. Both transports call the same `internal/ingest` service, use the same API-key auth and producer quota, and record the same latency histogram, so they can be compared like for like.

## Decision
Keep REST as the default public contract. Serve gRPC `notification.api.v1.NotificationService` (`CreateNotification`, `BatchCreateNotifications`, `GetNotification`) next to it on `:50051` from the same process, for internal or high-volume producers that can use generated clients. Transports stay thin: `internal/transport/rest` and `internal/transport/grpcapi` only map requests and errors, and all rules live in `internal/ingest`.

## Why this is better
- **gRPC wins where load is heavy.** At saturation it gave +22% throughput on single creates, +31% on batches, 35% lower p99, a third less server CPU per request and half the client CPU (**measured**, `docs/benchmarks.md`).
- **gRPC is smaller on the wire.** 28–52% fewer bytes per call in every scenario (**measured**). That matters for bandwidth-priced and remote producers.
- **REST stays cheaper and simpler at normal load.** At fixed rates of 5k/s and 20k/s the latency was identical, and REST used 29–37% less server CPU per request (**measured**). It works from curl, browsers and any language without code generation, and existing producers keep their contract.
- **Neither protocol is the bottleneck.** One API instance with DynamoDB Local on a laptop saturates at 2–3.4k req/s (**measured**; real DynamoDB is untested), while either protocol alone handles more than 100k req/s here. Offering both is cheap because the service layer is shared.

## What we give up
- Two transports to keep in step. The shared service and the parity tests (`grpcapi` mirrors the REST tests) limit drift, but a new field must be added to the proto, the JSON DTO and the mappers.
- gRPC clients need a small connection pool (one connection lost 16% in one scenario, four removed the gap) and per-call load balancing in Kubernetes. The Service is L4, so a single gRPC connection sticks to one pod.
- No TLS, reflection or health service on the gRPC port yet, and the Kubernetes manifests do not expose `:50051`.

## Evidence
**Measured:** `docs/benchmarks.md`, section "REST vs gRPC on the accept API". Three repetitions per scenario, a fresh server per run and a decision rule fixed before running. Raw results are in `loadtest/results/protobench-20261128.jsonl`.

## Revisit when
A producer sends sustained bulk traffic over a WAN (move them to gRPC batch), the API tier becomes CPU-bound rather than DynamoDB-bound, or browser clients need streaming (consider Connect, which serves gRPC, gRPC-Web and JSON from one handler).
