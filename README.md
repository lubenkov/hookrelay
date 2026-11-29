# hookrelay

[![CI](https://github.com/lubenkov/hookrelay/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/lubenkov/hookrelay/actions/workflows/ci.yml)

`hookrelay` accepts events for registered endpoints and delivers them over HTTP with retries, HMAC signatures, circuit breaking, and a dead-letter queue. PostgreSQL is the only stateful dependency.

## Architecture & Trade-offs

```
producer -> POST /v1/endpoints/{id}/events
              |
              v
       event + delivery (one transaction)
              |
              | FOR UPDATE SKIP LOCKED + lease
              v
       worker -> per-endpoint bulkhead -> circuit breaker
              |
              | signed POST, SSRF-checked dial
              v
          receiver
```

```
pending -> processing -> 2xx -> succeeded
              |
              +-> failure -> pending (backoff)
              |
              +-> max attempts -> dead -> replay -> pending
```

PostgreSQL stores the queue. Event creation and delivery creation happen in one transaction, and `(endpoint_id, idempotency_key)` is unique. Workers claim with `FOR UPDATE SKIP LOCKED` and a lease. The lease is reclaimed after a crash, and a lease token prevents a stale worker from overwriting a newer result. `LISTEN/NOTIFY` reduces latency; polling with jitter is the durable fallback.

A broker would add a second system without removing the database write. The cost is a lower throughput ceiling, acceptable for a webhook relay.

The SSRF check runs in `net.Dialer.Control`, after DNS resolution and immediately before connect. A pre-flight lookup would leave a DNS rebinding window. The check calls `Unmap()` and blocks loopback, private, link-local, CGNAT, multicast, unspecified, and reserved ranges. HTTP proxies are disabled. Redirects are not followed because a second URL would bypass target validation; every non-2xx response is a failed delivery.

Each endpoint has a bounded in-process semaphore and a circuit breaker. Open endpoints are excluded from claims. After cooldown, exactly one half-open probe is allowed. This state is local to each process.

Delivery is at least once. Receivers should deduplicate on `X-Hookrelay-Event`.

## Signing

```
X-Webhook-Signature: t=<unix_ts>,v1=<hex_hmac_sha256>
X-Hookrelay-Event: <event uuid>
X-Hookrelay-Delivery: <delivery uuid>
X-Hookrelay-Attempt: <n>
```

The signed value is `<unix_ts>.<raw_body>`. During rotation, both signatures are sent:

```
t=1700000000,v1=<primary>,v1=<secondary>
```

The secondary is used until `secondary_expires_at`. A receiver accepts either valid signature.

## Quick Start

```bash
docker compose up --build -d
```

Create an endpoint. Secrets must be at least 16 characters and are never returned by the API.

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

Send an event. `202` means new, `200` means the same key and body were already seen, `409` means the key was reused with a different body.

```bash
curl -sS http://localhost:8080/v1/endpoints/<endpoint-id>/events \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-42-created' \
  -d '{"order_id":42,"status":"created"}'
```

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/endpoints` | Create an endpoint. |
| `GET` | `/v1/endpoints` | List endpoints. |
| `GET` | `/v1/endpoints/{id}` | Get an endpoint. |
| `PATCH` | `/v1/endpoints/{id}` | Update URL, secrets, retry settings, or `disabled`. |
| `POST` | `/v1/endpoints/{id}/events` | Ingest raw body with `Idempotency-Key`. |
| `GET` | `/v1/dlq` | List dead deliveries. |
| `POST` | `/v1/dlq/{id}/replay` | Replay one dead delivery. |
| `POST` | `/v1/dlq/replay` | Replay up to 100 deliveries. |
| `GET` | `/healthz`, `/readyz`, `/metrics` | Liveness, Postgres readiness, Prometheus. |

`GET /v1/dlq` and endpoint lists accept `limit` and `offset`.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `HOOKRELAY_HTTP_ADDR` | `:8080` | Listen address. |
| `HOOKRELAY_DATABASE_URL` | local dev DSN | PostgreSQL connection string. |
| `HOOKRELAY_WORKERS` | `8` | Delivery workers. |
| `HOOKRELAY_LEASE` | `90s` | Claim lease; must exceed the delivery timeout. |
| `HOOKRELAY_MAX_BODY_BYTES` | `1048576` | API body limit; the database hard cap is 10 MiB. |
| `HOOKRELAY_BULKHEAD_PER_ENDPOINT` | `4` | Concurrent attempts per endpoint. |
| `HOOKRELAY_BREAKER_COOLDOWN` | `30s` | Time before a half-open probe. |
| `HOOKRELAY_SHUTDOWN_TIMEOUT` | `40s` | Delivery drain deadline. |
| `HOOKRELAY_AUTO_MIGRATE` | `true` | Apply embedded migrations on startup. |

Breaker thresholds, backoff, poll interval, and log level are also configurable; see `internal/config/config.go`.

## Tests

```bash
make test              # go test -race ./...
make test-integration  # needs DATABASE_URL
make lint
```

Unit tests cover SSRF edge cases, redirects, HMAC rotation, breaker transitions, bulkhead isolation, and backoff. Integration tests cover concurrent claiming, idempotency conflicts, and recovery of an expired lease by another worker.

## Benchmark

`cmd/bench` runs HTTP ingestion, the PostgreSQL claim path, and delivery against a local mock receiver. CPU and heap profiles are written through `runtime/pprof`.

One run on 2026-11-27:

| | |
|---|---|
| Environment | Windows 10 22H2, Intel Core i5-1135G7, 8 logical CPUs, Go 1.27.4, PostgreSQL 16.14 |
| Load | 5,000 events, 16 workers, 16 producers, 1 ms receiver delay |
| Throughput | 1,269.8 events/s |
| Attempt latency | p50 1.565 ms, p95 7.686 ms, p99 14.468 ms |
| Allocations | 32,202 bytes/event, 4.53 MB heap after GC |

```bash
export DATABASE_URL='postgres://postgres@127.0.0.1:55432/hookrelay?sslmode=disable'
go run ./cmd/bench \
  -database-url "$DATABASE_URL" \
  -events 5000 -warmup 500 \
  -workers 16 -ingest-concurrency 16 \
  -delay 1ms \
  -cpuprofile bench-cpu.pprof \
  -memprofile bench-heap.pprof
```

This is a loopback component benchmark, not a WAN measurement.

## Limits

- No API authentication; keep it behind a gateway.
- Secrets are stored as plaintext because the sender needs them.
- Breaker and bulkhead state is per process.
- No retention job; old events and deliveries grow until cleaned up.
- Redirects are not supported.
- PostgreSQL is a single point of failure unless the deployment provides HA.

## License

MIT. See [LICENSE](LICENSE).
