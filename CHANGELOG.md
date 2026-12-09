# Changelog

All notable changes to this module are documented here. Format loosely
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the module
follows [Semantic Versioning](https://semver.org/) from v1.0.0 on.

## [1.0.0] - 2026-12-09

The first stable release. It hardens the worker and stores against the failure
modes that matter in production (hung databases, lease overruns, odd error
text, broker stalls), adds four stores' worth of conformance testing, and
grows the adapter set to SQLite, SQS, SNS, Google Cloud Pub/Sub and webhooks,
plus Prometheus, OpenTelemetry and PostgreSQL LISTEN/NOTIFY.

### ⚠️ Breaking changes

- `xoutbox.Meta(e)` is renamed `xoutbox.MessageHeaders(e)`.
- `Failure.Err` is renamed `Failure.Error`.
- `postgres.Store` and `mysql.Store` no longer embed the internal
  `*sqlstore.Base`, which leaked internal helpers (`Q`, `Filter`) and mutable
  fields (`DB`, `Table`, ...) into the public API. Every operation is an
  explicit method with the same signature as before.
- `Stats.OldestPending` is the lag of the oldest *due* pending event, measured
  from when it became available. Events scheduled in the future no longer
  inflate it, which made it unusable for alerting.
- `WithHooks` is additive: several calls install several sets of hooks
  (previously the last call won).
- `storetest` moved from `internal/storetest` to the public `storetest`
  package with a generic `Harness`, so custom stores can run the suite.
- `NewWorker` panics on a nil store or publisher instead of failing later.
- **MySQL stores timestamps in UTC** (`UTC_TIMESTAMP`) instead of the session
  time zone. Before, a non-UTC `time_zone` with daylight saving could delay due
  events and lease recovery by an hour at the switch, and sessions with
  different time zones disagreed on due times. If your MySQL time zone is not
  UTC, events pending at the moment of the upgrade become due shifted by the
  UTC offset once; nothing else changes. MySQL 8.0.13+ is required (expression
  defaults in the schema).

### Fixed

- **Events could get stuck on PostgreSQL** when a publisher error message
  contained invalid UTF-8 or a NUL byte, or was cut mid-character by the
  2000-byte truncation: PostgreSQL rejected the `MarkFailed` update, so the
  event stayed leased until it expired, again and again. Error text is now
  sanitized and truncated on a rune boundary.
- **A hung database hung the worker forever**, including graceful shutdown:
  store calls ran on an uncancellable context with no deadline. Every store
  call is now bounded by `WithStoreTimeout` (default 30s).
- **The Kafka publisher ignored the publish timeout**: sarama's
  `SyncProducer` cannot be cancelled, so a slow cluster could hold a publish
  past the lease and let another worker publish the same events. `Publish` and
  `PublishBatch` now return when the context is done.
- **Lease overruns** (from the work in progress since v0.1.0): the worker no
  longer starts an event it couldn't publish *and commit* inside its lease.
  Such events are handed back without consuming an attempt. The lease is never
  below 2× the publish timeout.
- `ExponentialBackoff` could overflow to a near-zero delay for large bases or
  attempt counts, and panicked on a negative max. It is now overflow-free.
- A panicking hook crashed the process. Hooks are now contained and logged.
- A panicking `BatchPublisher` lost the panic message. It is now recorded as
  the failure reason.
- `RunOnce` called with a context that was cancelled mid-batch could leave
  published events leased until expiry. Outcomes are now always committed.
- The RabbitMQ publisher silently reconnected after `Close`. It now returns
  `rabbitmq.ErrClosed`, and `Close` is idempotent.
- **RabbitMQ could hang past the publish timeout during a broker resource
  alarm** (`connection.blocked`): amqp091 writes ignore the context once
  started, so the worker — and its shutdown — could block indefinitely.
  Publishes now fail fast with the retryable `rabbitmq.ErrBlocked` while the
  broker blocks, never wait past their deadline, and `Close` unblocks a stuck
  write.
- **Per-key ordering was not honored by batch publishers** (every built-in
  broker publisher): a failed event's successor with the same key could still
  be published in the same batch. Batches are now sent in rounds holding at
  most one event per key; events behind a failure are held back without
  consuming an attempt. A batch without shared keys is still one call.
- **Strict ordering drained a busy key at one event per poll interval**,
  because a claim returns one event per key and the worker re-polled
  immediately only after a full batch. It now re-polls immediately whenever a
  batch published something.
- **Kafka:** a message above `Producer.MaxMessageBytes` (rejected client-side
  with a `ConfigurationError`) was retried until its attempts ran out; it is
  now permanent.
- **Webhook:** redirects were followed, turning the POST into a body-less GET
  whose 2xx marked the event published although the receiver never got it.
  Redirects are no longer followed. Configured headers (e.g. `Authorization`)
  can no longer be overridden by event headers.
- Kafka: whole-batch errors are now classified (oversized/invalid messages are
  permanent); more permanent errors are recognized (`ErrInvalidTopic`,
  `ErrInvalidRecord`, `ErrMessageSetSizeTooLarge`); headers are sent in a
  deterministic order; a zero `CreatedAt` no longer sends a zero timestamp.
- NATS: oversized payloads and invalid subjects are permanent instead of
  being retried forever.
- `Requeue` with more than 1000 IDs is chunked (it could exceed placeholder limits).

### Added

- **Stores:** `sqlite` (SQLite 3.35+, any driver) and `memstore` (in-memory,
  for tests and local development). `WithDeduplication()` on every store
  (from the v0.1.0 work in progress): inserts skip existing IDs, so producers
  can retry with deterministic IDs.
- **Publishers:** `sqs` and `sns` (standard + FIFO, batch APIs, automatic
  handling of binary/empty bodies and the 10-attribute limit), `gcppubsub`
  (ordering keys with automatic resume after a failure), and `webhook`
  ([Standard Webhooks](https://www.standardwebhooks.com) signing, a `Verify`
  helper for receivers; only statuses no retry can fix — 400, 405, 410, 413,
  414, 415, 422, 501 — dead-letter immediately, so a receiver mid-deploy or a
  credential rotation does not dead-letter a stream).
- `xoutbox.NewRouter` with `TopicRoute`, `PrefixRoute`, `DefaultRoute`: send
  each event to a different publisher. Batch-capable when every target is.
- `postgres.WithNotify` + `postgres/pgnotify.Listen`: wake workers in other
  processes the instant a transaction commits, via `LISTEN/NOTIFY`.
- `prometheus` package: delivery counters, publish-lag and batch histograms,
  store-error counters, and a backlog collector.
- `otel` package: trace context captured at insert time and continued through
  a PRODUCER span into the message headers.
- `Worker.Health()` for liveness/readiness probes; `Hooks.OnBatch` with a
  `BatchResult` summary; `WithStoreTimeout`; `ConstantBackoff`.
- `xoutbox.ExecFunc` to insert through drivers that aren't `database/sql`
  (e.g. a native pgx transaction).
- Empty `Event.Topic` is accepted by stores, for publishers with a default topic.
- Package documentation and runnable examples.

### Testing and tooling

- One conformance suite (`storetest`) runs against PostgreSQL, MySQL, SQLite
  and `memstore`. It covers transactions, leases, lease ownership, ordering,
  deduplication, dead-lettering, requeue, stats, reaping, large batches,
  unusual error text and four concurrent workers delivering exactly once.
- An independent review pass before the release; every finding is fixed and
  covered by a test.
- Integration tests against real Kafka (including a consume round-trip),
  NATS, RabbitMQ, Redis and SQS (ElasticMQ, standard and FIFO), plus the
  official Standard Webhooks test vector.
- golangci-lint configuration and `govulncheck` in CI. Every test runs with `-race`.
- A release workflow publishes `RELEASE_NOTES.md` as the GitHub release.

## [0.1.0]

Production-ready rewrite with multi-broker support (PostgreSQL and MySQL
stores; Kafka, NATS JetStream, RabbitMQ and Redis publishers).
