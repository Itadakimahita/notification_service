| Scenario | Proto | Reps | req/s (min–max) | items/s | p50 ms | p95 ms | p99 ms (min–max) | Wire B/req | Server CPU µs/req | Client CPU µs/req | Server allocs/req | Server KB/req | Errors | Verified |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| grpc postgres create | grpc | 3 | 10019 (8790–10338) | 10019 | 4.962 | 11.610 | 41.982 (37.149–45.389) | 355 | 86.6 | 52.8 | 188 | 9.2 | 0 | true |
| grpc postgres get | grpc | 3 | 6483 (5847–6934) | 6483 | 4.395 | 56.400 | 71.110 (70.077–75.506) | 424 | 94.6 | 55.8 | 202 | 9.0 | 0 | true |
| grpc scylla create | grpc | 3 | 6196 (5899–7246) | 6196 | 6.800 | 21.326 | 31.367 (29.122–39.916) | 358 | 130.2 | 64.4 | 250 | 13.7 | 0 | true |
| grpc scylla get | grpc | 3 | 33152 (31898–33267) | 33152 | 1.756 | 3.035 | 4.743 (4.277–5.437) | 401 | 90.1 | 39.4 | 228 | 13.5 | 0 | true |
