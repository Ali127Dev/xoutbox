# xoutbox v1.0.0

The first stable release of xoutbox, a transactional outbox for Go. From this version the public API follows semantic versioning.

```sh
go get github.com/Ali127Dev/xoutbox@v1.0.0
```

## Highlights

### 🛡️ Hardened for real failure modes

| Problem in v0.1 | v1.0.0 |
|---|---|
| A publisher error with invalid UTF-8, a NUL byte, or a 2000-byte cut mid-character made PostgreSQL reject `MarkFailed`. **The event stayed stuck** | Error text is sanitized and safely truncated |
| A hung database connection **hung the worker and its shutdown forever** | Every store call is bounded by `WithStoreTimeout` (default 30s) |
| Kafka publishes **ignored the publish timeout**, so a slow cluster could outlive the lease and cause duplicate publishes | Kafka publishes honor the context |
| A worker could start publishing events it had no lease left to finish | It hands them back without consuming an attempt |
| Backoff could overflow to near-zero delays | Overflow-free backoff |
| A panicking metrics hook **crashed the process** | Hooks are contained and logged |
| RabbitMQ silently reconnected after `Close` | Returns `ErrClosed` |
| During a RabbitMQ memory/disk alarm a publish could block **forever**, holding up the worker and its shutdown | Fails fast with a retryable `ErrBlocked`, never waits past its deadline |
| Batch publishers (every built-in broker) could publish a key's next event after its predecessor failed | Batches are sent in per-key rounds; events behind a failure are held back |
| With strict ordering, a busy key drained at **one event per poll interval** | Re-polls immediately while work is flowing |
| Kafka retried messages too large for the producer until they ran out of attempts | Dead-lettered immediately (permanent) |
| MySQL times followed the session time zone, so a DST switch could stall events and lease recovery for an hour | All MySQL times are UTC |

### 🔌 More adapters

| | New |
|---|---|
| **Stores** | `sqlite` (any driver) · `memstore` (in-memory, for tests) |
| **Publishers** | `sqs` and `sns` (standard + FIFO) · `gcppubsub` · `webhook` ([Standard Webhooks](https://www.standardwebhooks.com) signing + `Verify`) |
| **Routing** | `xoutbox.NewRouter`: send each topic to a different broker |
| **Latency** | `postgres.WithNotify` + `pgnotify.Listen`: wake workers in other processes the instant a transaction commits |
| **Observability** | `prometheus` metrics + backlog collector · `otel` trace propagation · `Worker.Health()` · `Hooks.OnBatch` |
| **Drivers** | `xoutbox.ExecFunc`: insert through a native pgx transaction |
| **Idempotent inserts** | `WithDeduplication()` on every store |

Existing adapters: PostgreSQL, MySQL/MariaDB, Kafka, NATS JetStream, RabbitMQ, Redis Streams/Pub/Sub.

### ✅ Verified behaviour

- One public conformance suite (`storetest`) runs against PostgreSQL, MySQL, SQLite and memstore. It covers leases, ownership, strict ordering, deduplication, dead-letter/requeue, stats, reaping, 2,500-event batches, hostile error text, and 4 concurrent workers delivering every event exactly once. You can run it against your own store.
- Integration tests run against real Kafka (consume round-trip), NATS, RabbitMQ, Redis and SQS (standard + FIFO dedup). The webhook signer is checked against the official Standard Webhooks test vector.
- Every test runs under `-race`. golangci-lint reports zero issues, and CI runs `govulncheck`.

## ⚠️ Upgrading from v0.1

- `xoutbox.Meta(e)` → `xoutbox.MessageHeaders(e)`
- `Failure.Err` → `Failure.Error`
- Store types no longer embed the internal SQL base type. Every operation is still a method, but internal helpers like `store.Q()` are gone.
- `Stats.OldestPending` is now the lag of the oldest **due** event, so future-scheduled events no longer inflate it.
- `WithHooks` is additive.
- `internal/storetest` → public `storetest` with a generic `Harness`.
- **MySQL** now keeps times in UTC and requires MySQL 8.0.13+. If your MySQL `time_zone` isn't UTC, events pending at the moment you upgrade are shifted by the UTC offset once.

No schema migration is needed: existing outbox tables work as-is.

See [CHANGELOG.md](CHANGELOG.md) for every change and [README.md](README.md) for the full guide, including a production checklist.
