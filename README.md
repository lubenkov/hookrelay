# hookrelay

[![CI](https://github.com/lubenkov/hookrelay/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/lubenkov/hookrelay/actions/workflows/ci.yml)

`hookrelay` is a domain-independent webhook delivery service. A producer posts an event for a registered endpoint, and `hookrelay` delivers it with signed HTTP requests, retries, circuit breaking, and a dead-letter queue. PostgreSQL is the only stateful dependency.

## Problem

Sending a webhook from a request handler is unreliable. The receiver can be slow, return errors, or disappear. A process can crash after accepting an event but before delivering it. Duplicate producer retries must not create duplicate events.

`hookrelay` separates event acceptance from delivery and makes both durable. Event ingestion is transactional and idempotent. Delivery is leased from PostgreSQL, recovered after process failure, and bounded per endpoint so that one slow receiver cannot consume the whole worker pool.

## Architecture

```
producer
   |
   | POST /v1/endpoints/{id}/events
   v
+-------------------+       +--------------------------------------+
| HTTP API          |       | PostgreSQL                           |
|                   |       |                                      |
| validate          | ----> | events + deliveries (one transaction) |
| idempotency       |       | NOTIFY hookrelay_deliveries           |
| DLQ replay        |       | leases, attempts, status, DLQ         |
+-------------------+       +------------------+-------------------+
                                               ^
                                               | FOR UPDATE SKIP LOCKED
                                               | next_attempt_at, locked_until
                                               |
                                    +----------+-----------+
                                    | worker pool          |
                                    |                      |
                                    | per-endpoint bulkhead|
                                    | per-endpoint breaker |
                                    +----------+-----------+
                                               |
                                               | HMAC-SHA256 signed POST
                                               | SSRF-checked dial
                                               v
                                        receiver endpoint
```

Delivery lifecycle:

```
pending --claim--> processing --2xx--> succeeded
   ^                    |
   |                    +--retryable failure--> pending (next_attempt_at)
   |                    |
   +--------------------+--attempts >= max_attempts--> dead
                                                  |
                                                  +--replay--> pending
```

Workers are woken by PostgreSQL `LISTEN/NOTIFY`; a poll with jitter is the fallback when a notification is missed. A claim selects both due pending deliveries and processing deliveries whose lease expired. The lease token fences stale workers: a worker whose lease was taken over cannot overwrite the newer attempt result.

## Architecture & Trade-offs

### PostgreSQL `SKIP LOCKED` instead of Kafka or RabbitMQ

Event creation and delivery creation must be atomic, and `(endpoint_id, idempotency_key)` must be enforced against concurrent producers. PostgreSQL gives both in one transaction. The queue is a partial index over `deliveries`; workers claim with `FOR UPDATE SKIP LOCKED`, and a lease makes an unacknowledged delivery visible again after a crash.

The cost is a lower throughput ceiling and more database write load than a dedicated log. For a webhook relay, the delivery rate is usually far below the rate a single PostgreSQL primary can sustain, and operational simplicity is worth more than a second distributed system. If the workload outgrows one primary, the next step is partitioning by endpoint or moving to an outbox plus a dedicated broker, not adding a broker while keeping the same transaction boundary.

`LISTEN/NOTIFY` is not durable. It only reduces latency, so the polling fallback is required and is always enabled. The notification payload is not treated as state.

### `Dialer.Control` instead of pre-flight DNS

Resolving a hostname in the API and checking the resulting IP before `http.Client.Do` leaves a time-of-check to time-of-use gap: DNS can return a public address during validation and a private address during the actual dial. `hookrelay` checks the address inside `net.Dialer.Control`, after the resolver has produced the `IP:port` that will be connected to. The check calls `netip.Addr.Unmap()`, which closes the IPv4-mapped IPv6 bypass such as `::ffff:127.0.0.1`.

The policy blocks loopback, RFC1918, RFC4193, link-local (including `169.254.169.254`), CGNAT `100.64.0.0/10`, multicast, unspecified, and reserved/documentation ranges. Environment HTTP proxies are disabled because a proxy would change the address being checked.

### Redirects are disabled

A redirect is an attacker-controlled second URL. Following it would bypass any validation of the original target. `CheckRedirect` returns `http.ErrUseLastResponse`, and every non-2xx response is a failed delivery, including 3xx. Receivers must expose their final URL.

### Per-endpoint isolation

A slow receiver with a 30 second timeout can otherwise occupy every worker. Each endpoint has a bounded in-process semaphore, so at most `HOOKRELAY_BULKHEAD_PER_ENDPOINT` requests are in flight to it. When the semaphore is full, the delivery is deferred without an HTTP attempt. Circuit breakers open after consecutive failures or a failure ratio in a rolling window. Open endpoints are excluded from claims, so their deliveries do not consume worker slots; after the cooldown, exactly one half-open probe is allowed.

Breaker and bulkhead state is per process. Multiple instances each learn independently. This is intentional for a small deployment and is a limitation for large fleets.

### Delivery semantics

Delivery is at least once. A process can crash after the receiver returns 2xx but before the result is committed. The lease then expires and the delivery is retried. Receivers should deduplicate on `X-Hookrelay-Event` (the event UUID); the delivery UUID and attempt number are also sent.

The attempt counter is incremented only when an HTTP attempt is recorded, not when a job is claimed. A crash before the request does not consume the retry budget.

## Security

Outbound requests carry:

```
X-Webhook-Signature: t=<unix_ts>,v1=<hex_hmac_sha256>
X-Hookrelay-Event: <event uuid>
X-Hookrelay-Delivery: <delivery uuid>
X-Hookrelay-Attempt: <n>
```

The signed value is:

```
<unix_ts>.<raw_request_body>
```

The signature is lowercase hex HMAC-SHA256 over those bytes. During secret rotation, the API stores `secondary_secret` and `secondary_expires_at`; while the secondary is active, the header contains both signatures:

```
t=1700000000,v1=<primary>,v1=<secondary>
```

A receiver accepts the request if either signature matches, which allows the producer to rotate secrets without a delivery gap.

Responses are read through `io.LimitReader` with a 4 KiB cap for error snippets. Request bodies are capped by `HOOKRELAY_MAX_BODY_BYTES`.

## Quick Start

Docker Compose starts the service and PostgreSQL 16:

```bash
docker compose up --build -d
```

Create an endpoint. Secrets must be at least 16 characters. They are never returned by the API.

```bash
curl -sS http://localhost:8080/v1/endpoints \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "orders",
    "url": "https://receiver.example.com/hooks/orders",
    "primary_secret": "replace-with-a-long-random-secret",
    "max_attempts": 8,
    "timeout_ms": 30000
  }'
```

Post an event with an idempotency key:

```bash
curl -sS http://localhost:8080/v1/endpoints/<endpoint-id>/events \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-42-created' \
  -d '{"order_id":42,"status":"created"}'
```

The first request returns `202 Accepted`. Repeating the same key with the same body returns `200 OK` and the original event and delivery ids. Reusing the key with a different body returns `409 Conflict`.

Stop the stack:

```bash
docker compose down
```

## API

### Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/endpoints` | Create an endpoint. Returns `201`; secrets are omitted. |
| `GET` | `/v1/endpoints` | List endpoints with `limit` and `offset`. |
| `GET` | `/v1/endpoints/{id}` | Get one endpoint. |
| `PATCH` | `/v1/endpoints/{id}` | Update URL, secrets, rotation expiry, retry count, timeout, or `disabled`. |

### Events

| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/endpoints/{id}/events` | Ingest raw event body. Requires `Idempotency-Key`. `202` new, `200` duplicate, `409` key conflict. |

The raw body is preserved byte for byte for signing and delivery. `Content-Type` is stored with the event and sent to the receiver.

### Dead-letter queue

| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/dlq` | List dead deliveries with `limit` and `offset`. |
| `POST` | `/v1/dlq/{id}/replay` | Requeue one dead delivery. |
| `POST` | `/v1/dlq/replay` | Requeue up to 100 deliveries with `{"delivery_ids":["..."]}`. |

Replay resets `attempts` to zero, clears the lease, schedules the delivery immediately, and emits a notification.

### Operational

| Method | Path | Description |
|---|---|---|
| `GET` | `/healthz` | Liveness. |
| `GET` | `/readyz` | Readiness; pings PostgreSQL. |
| `GET` | `/metrics` | Prometheus text exposition. |

### Metrics

| Metric | Type | Labels |
|---|---|---|
| `hookrelay_deliveries_total` | counter | `status` (`succeeded`, `dead`) |
| `hookrelay_delivery_attempts_total` | counter | `result` (`success`, `failure`) |
| `hookrelay_delivery_attempt_duration_seconds` | histogram | `result` |
| `hookrelay_delivery_deferred_total` | counter | `reason` (`bulkhead_saturated`, `circuit_open`) |
| `hookrelay_queue_depth` | gauge | `status` |
| `hookrelay_circuit_breakers_open` | gauge | none |
| `hookrelay_ssrf_blocked_total` | counter | `reason` |

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `HOOKRELAY_HTTP_ADDR` | `:8080` | HTTP listen address. |
| `HOOKRELAY_DATABASE_URL` | local dev DSN | PostgreSQL connection string. |
| `HOOKRELAY_WORKERS` | `8` | Delivery worker goroutines. |
| `HOOKRELAY_LEASE` | `90s` | Must exceed the maximum delivery timeout. |
| `HOOKRELAY_POLL_INTERVAL` | `500ms` | Base fallback poll interval; jitter is applied. |
| `HOOKRELAY_MAX_BODY_BYTES` | `1048576` | Maximum event body; PostgreSQL enforces a 10 MiB hard cap. |
| `HOOKRELAY_MAX_DELIVERY_TIMEOUT` | `30s` | Upper bound for per-endpoint `timeout_ms`. |
| `HOOKRELAY_BULKHEAD_PER_ENDPOINT` | `4` | Concurrent HTTP attempts per endpoint per process. |
| `HOOKRELAY_BREAKER_CONSECUTIVE_FAILURES` | `5` | Consecutive failures that open a breaker. |
| `HOOKRELAY_BREAKER_FAILURE_RATIO` | `0.5` | Ratio that opens a breaker after the minimum samples. |
| `HOOKRELAY_BREAKER_MIN_REQUESTS` | `10` | Minimum window samples for the ratio rule. |
| `HOOKRELAY_BREAKER_WINDOW` | `20` | Rolling outcome window. |
| `HOOKRELAY_BREAKER_COOLDOWN` | `30s` | Time before a half-open probe. |
| `HOOKRELAY_BACKOFF_BASE` | `1s` | Full-jitter backoff base. |
| `HOOKRELAY_BACKOFF_MAX` | `5m` | Backoff cap. |
| `HOOKRELAY_SHUTDOWN_TIMEOUT` | `40s` | Drain deadline for in-flight deliveries. |
| `HOOKRELAY_AUTO_MIGRATE` | `true` | Apply embedded migrations on startup. |
| `HOOKRELAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. |

Migrations are embedded in the binary and also exist in `migrations/`. `schema_migrations` records applied versions under a transaction-scoped advisory lock.

## Development

Requirements: Go 1.26+, PostgreSQL 16.

```bash
make build
make test
make test-integration
make lint
make bench
```

`make test` runs `go test -race ./...`; integration tests skip when `DATABASE_URL` is absent. `make test-integration` uses `postgres://hookrelay:hookrelay@localhost:5432/hookrelay?sslmode=disable` unless overridden.

The unit tests cover SSRF address policy (IPv4, IPv6, mapped IPv6, CGNAT, metadata, multicast, unspecified), redirect refusal, HMAC fixed vectors, dual signatures during rotation, breaker transitions, bulkhead isolation, and backoff bounds. The integration tests require PostgreSQL and cover concurrent `SKIP LOCKED` claiming, idempotency `200`/`409`, and recovery of an expired processing lease by a second worker.

## Benchmark

`cmd/bench` starts a local mock receiver, ingests events through the real HTTP API, runs the real PostgreSQL claim and delivery path, and measures wall-clock throughput and attempt latency. CPU and heap profiles are written with `runtime/pprof`.

Measured on 2026-11-27:

| Item | Value |
|---|---|
| OS | Windows 10 Pro 22H2, build 19045, x64 |
| CPU | 11th Gen Intel Core i5-1135G7 @ 2.40 GHz, 8 logical CPUs |
| Go | go1.27.4 windows/amd64 |
| PostgreSQL | 16.14, local TCP, default durability settings |
| Events | 5,000 |
| Workers / producers | 16 / 16 |
| Mock receiver delay | 1 ms |
| Mock receiver errors | 0 |
| Throughput | 1,269.8 events/s |
| Wall time | 3.938 s |
| Enqueue time | 3.321 s |
| Attempt p50 | 1.565 ms |
| Attempt p95 | 7.686 ms |
| Attempt p99 | 14.468 ms |
| Attempt max | 96.476 ms |
| Attempts | 5,000, all succeeded |
| Allocated | 161,008,616 bytes total; 32,202 bytes/event |
| Heap after GC | 4,530,048 bytes |
| pprof sampled alloc_space | 176.48 MB total |
| pprof heap inuse_space | 6.69 MB |

The `pprof` allocation profile attributed the largest sampled allocations to `net/textproto.readMIMEHeader` (16.51 MB), `net/textproto.MIMEHeader.Set` (10.50 MB), `context.(*cancelCtx).propagateCancel` (9.50 MB), and `pgx` context-watch registration (9.00 MB). These are profiles of the benchmark process, including both the API server and HTTP client.

Reproduction command:

```bash
export DATABASE_URL='postgres://postgres@127.0.0.1:55432/hookrelay?sslmode=disable'
go run ./cmd/bench \
  -database-url "$DATABASE_URL" \
  -events 5000 \
  -warmup 500 \
  -workers 16 \
  -ingest-concurrency 16 \
  -delay 1ms \
  -cpuprofile bench-cpu.pprof \
  -memprofile bench-heap.pprof
```

Inspect profiles with:

```bash
go tool pprof -top -sample_index=alloc_space bench-heap.pprof
go tool pprof -top bench-cpu.pprof
```

The receiver and PostgreSQL run on the same loopback interface. The result is a local component benchmark, not a WAN delivery measurement. A single run is reported; throughput varies with filesystem, PostgreSQL settings, and background load.

## Known Limitations

- The API has no authentication. Put it behind an authenticated gateway or restrict it to a private network.
- Endpoint secrets are stored as plaintext because the sender must recover them. Database encryption at rest and access control are deployment responsibilities.
- Delivery is at least once. Receivers must deduplicate using `X-Hookrelay-Event`.
- Breaker and bulkhead state is local to each process. Instances do not share failure state.
- `LISTEN/NOTIFY` is best effort; the fallback poll is the correctness mechanism.
- There is no retention job. Succeeded and dead rows grow until the operator archives or deletes them.
- Endpoint deletion is not exposed; disable an endpoint instead.
- Redirects are intentionally not supported.
- PostgreSQL is a single point of failure unless the deployment provides a highly available cluster.

## License

MIT. See [LICENSE](LICENSE).
