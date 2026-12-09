# xoutbox

[![Go Reference](https://pkg.go.dev/badge/github.com/Ali127Dev/xoutbox.svg)](https://pkg.go.dev/github.com/Ali127Dev/xoutbox)
[![CI](https://github.com/Ali127Dev/xoutbox/actions/workflows/ci.yml/badge.svg)](https://github.com/Ali127Dev/xoutbox/actions/workflows/ci.yml)

**A production-grade [Transactional Outbox](https://microservices.io/patterns/data/transactional-outbox.html) for Go.**
Write events in the same database transaction as your business data, and xoutbox delivers them to
**Kafka, NATS JetStream, RabbitMQ, Redis, Amazon SQS / SNS, Google Cloud Pub/Sub or any HTTP endpoint**.
It handles crash recovery, retries, dead-lettering and per-key ordering, and needs no distributed transactions.

```
┌──────────── your service ────────────┐                ┌───────────────────┐
│ BEGIN                                │                │ Kafka · NATS      │
│   INSERT INTO orders ...             │     Worker     │ RabbitMQ · Redis  │
│   INSERT INTO outbox ...  ◄──────────┼─── claim ────► │ SQS · SNS         │
│ COMMIT                               │    publish     │ Pub/Sub · Webhook │
└──────────────────────────────────────┘                └───────────────────┘
```

- [Features](#features)
- [Install and packages](#install-and-packages)
- [Quick start](#quick-start-postgres--kafka)
- [Writing events](#writing-events)
- [Publishers](#publishers)
- [Delivery guarantees and ordering](#delivery-guarantees-and-ordering)
- [Worker configuration](#worker-configuration)
- [Instant wake-up](#instant-wake-up)
- [Observability](#observability)
- [Operations](#operations)
- [Schema](#schema)
- [Testing your code](#testing-your-code)
- [Custom stores and publishers](#custom-stores-and-publishers)
- [Production checklist](#production-checklist)
- [Upgrading from v0.1](#upgrading-from-v01)

## Features

| | |
|---|---|
| **Atomic writes** | `store.Insert(ctx, tx, events...)` takes a `*sql.Tx` / `*sql.DB` / `*sql.Conn`, or a native pgx transaction via `xoutbox.ExecFunc` |
| **Horizontal scaling** | Run any number of workers on any number of pods. Rows are claimed with `FOR UPDATE SKIP LOCKED` and **leases** |
| **Crash recovery** | If a worker dies mid-batch, its lease expires and another worker picks the events up |
| **Lease safety** | A worker never starts a publish it couldn't finish and commit inside its lease. Stragglers are handed back without losing an attempt |
| **Per-key ordering** | Events with the same `Key` are published in order. `WithOrdering()` gives strict head-of-line ordering across retries and workers |
| **Retries and dead-letter** | Exponential backoff with jitter, per-event `MaxAttempts`, `xoutbox.Permanent(err)` for unrecoverable errors, `Requeue()` to replay |
| **Poison-pill protection** | Attempts are counted on *claim*, so an event that crashes the worker can't loop forever |
| **Deduplication** | `WithDeduplication()` lets producers retry inserts with deterministic IDs. NATS, SQS FIFO and SNS FIFO de-duplicate on the event ID |
| **Delayed events** | `event.WithDelay(10*time.Minute)` |
| **Batching** | Kafka `SendMessages`, NATS async acks, RabbitMQ pipelined confirms, Redis pipelines, SQS/SNS batch APIs, Pub/Sub bundling |
| **Low latency** | Adaptive polling, `worker.Notify()` after commit, and cross-process wake-ups through PostgreSQL `LISTEN/NOTIFY` |
| **Multi-broker routing** | `xoutbox.NewRouter` sends each topic to a different publisher |
| **Bounded everything** | Every publish **and every store call** has a timeout, so a hung broker or database can't hang the worker or its shutdown |
| **Graceful shutdown** | The in-flight batch is always finished and committed before `Run` returns |
| **Observability** | `log/slog` logging, additive `Hooks`, Prometheus metrics, OpenTelemetry trace propagation, `Health()` for probes, `Stats()` for backlog alerts |
| **Panic safe** | A panicking publisher counts as a failed attempt. Panicking hooks are contained |
| **Tested** | One conformance suite for every store, run against real PostgreSQL, MySQL and SQLite, plus integration tests against real Kafka, NATS, RabbitMQ, Redis and SQS (ElasticMQ). The race detector runs on every test |

## Install and packages

```bash
go get github.com/Ali127Dev/xoutbox
```

Requires Go 1.26+. Each adapter is its own package, so you only compile the clients you import.

| Package | What | Notes |
|---|---|---|
| `xoutbox` | Core: `Event`, `Worker`, `Router`, interfaces | Standard library only |
| `xoutbox/postgres` | Store: PostgreSQL 12+ | Single-round-trip claim. Works with `pgx/stdlib`, `lib/pq`, and native pgx via `ExecFunc` |
| `xoutbox/postgres/pgnotify` | Instant wake-up via `LISTEN/NOTIFY` | pgx |
| `xoutbox/mysql` | Store: MySQL 8.0.13+, MariaDB 10.6+ | `go-sql-driver/mysql`; all times UTC |
| `xoutbox/sqlite` | Store: SQLite 3.35+ | Any driver (modernc or mattn). For single-node, edge and desktop apps |
| `xoutbox/memstore` | Store: in-memory | For tests, examples and local development |
| `xoutbox/kafka` | Apache Kafka | IBM/sarama: idempotent producer, `acks=all`, key partitioning |
| `xoutbox/nats` | NATS JetStream | `Nats-Msg-Id` = event ID, so redeliveries are **de-duplicated** by the stream |
| `xoutbox/rabbitmq` | RabbitMQ | Publisher confirms, persistent messages, auto-reconnect |
| `xoutbox/redis` | Redis Streams / Pub/Sub | Standalone, Sentinel, Cluster; `MAXLEN ~` trimming |
| `xoutbox/sqs` | Amazon SQS (standard + FIFO) | aws-sdk-go-v2; FIFO group = key, dedup = event ID |
| `xoutbox/sns` | Amazon SNS (standard + FIFO) | aws-sdk-go-v2 |
| `xoutbox/gcppubsub` | Google Cloud Pub/Sub | Ordering keys with automatic resume after a failure |
| `xoutbox/webhook` | HTTP endpoints | [Standard Webhooks](https://www.standardwebhooks.com) signing, plus `Verify` for receivers |
| `xoutbox/prometheus` | Prometheus metrics | Counters and histograms from hooks, plus backlog gauges |
| `xoutbox/otel` | OpenTelemetry tracing | The consumer's trace continues from the request that wrote the event |
| `xoutbox/storetest` | Conformance suite | Verify your own `Store` |

## Quick start (Postgres → Kafka)

```go
db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
if err != nil {
    log.Fatal(err)
}

store := postgres.New(db)                  // postgres.WithTable("events_outbox"), postgres.WithOrdering(), ...
if err := store.Migrate(ctx); err != nil { // or put store.SchemaSQL() in your migrations
    log.Fatal(err)
}

pub, err := kafka.New(kafka.Config{Brokers: []string{"localhost:9092"}})
if err != nil {
    log.Fatal(err)
}
defer pub.Close()

worker := xoutbox.NewWorker(store, pub,
    xoutbox.WithBatchSize(200),
    xoutbox.WithConcurrency(16),
    xoutbox.WithCleanup(time.Minute, 72*time.Hour), // delete published rows after 3 days
)
go worker.Run(ctx) // returns nil once ctx is cancelled and the in-flight batch is committed
```

## Writing events

```go
func (s *Service) CreateOrder(ctx context.Context, o Order) error {
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    if _, err := tx.ExecContext(ctx, `INSERT INTO orders (id, total) VALUES ($1, $2)`, o.ID, o.Total); err != nil {
        return err
    }

    evt, err := xoutbox.NewJSONEvent("orders", "order.created", o) // topic, type, payload
    if err != nil {
        return err
    }
    evt = evt.WithKey(o.CustomerID).WithHeader("tenant", o.TenantID)

    if err := s.outbox.Insert(ctx, tx, evt); err != nil {
        return err
    }
    if err := tx.Commit(); err != nil {
        return err
    }
    s.worker.Notify() // optional: publish right away instead of waiting for the next poll
    return nil
}
```

| Event field / helper | Meaning |
|---|---|
| `ID` | Unique ID. `NewEvent` sets a UUIDv7. Set your own deterministic ID together with `WithDeduplication()` to make inserts idempotent |
| `Topic` | Destination (Kafka topic, NATS subject, routing key, stream, Pub/Sub topic, ...). It can be empty if the publisher has a default |
| `Key` | Ordering / partition key, e.g. an aggregate ID |
| `Type` | Free-form name such as `order.created` |
| `Payload`, `Headers` | Message body and headers. `NewJSONEvent` sets `content-type: application/json` |
| `.WithDelay(d)` | Don't publish before `d` has elapsed |
| `.WithMaxAttempts(n)` | Per-event attempt limit (store default 10) |

**Native pgx transactions** (no `database/sql`):

```go
err := store.Insert(ctx, xoutbox.ExecFunc(func(ctx context.Context, q string, args ...any) (sql.Result, error) {
    _, err := pgxTx.Exec(ctx, q, args...)
    return nil, err
}), evt)
```

## Publishers

```go
// Kafka
pub, err := kafka.New(kafka.Config{Brokers: brokers, DefaultTopic: "events"})

// NATS JetStream: exactly-once into the stream, thanks to Nats-Msg-Id dedup
js, _ := jetstream.New(nc)
pub := xnats.New(js, xnats.WithSubjectPrefix("events.")) // topic "orders" → subject "events.orders"

// RabbitMQ (confirms + persistent + auto-reconnect)
pub, err := rabbitmq.New(rabbitmq.Config{URL: "amqp://guest:guest@localhost:5672/", Exchange: "events"})

// Redis Streams
pub := xredis.New(rdb, xredis.Config{MaxLen: 1_000_000}) // xredis.PubSub for fire-and-forget

// Amazon SQS / SNS
pub := xsqs.New(sqs.NewFromConfig(awsCfg), xsqs.Config{QueueURL: queueURL})
pub := xsns.New(sns.NewFromConfig(awsCfg), xsns.Config{TopicARN: topicARN})

// Google Cloud Pub/Sub
pub := gcppubsub.New(psClient, gcppubsub.Config{Ordering: true})

// Signed webhooks
pub, err := webhook.New(webhook.Config{URL: "https://partner.example.com/hooks", Secret: os.Getenv("WEBHOOK_SECRET")})

// Anything else
pub := xoutbox.PublisherFunc(func(ctx context.Context, e xoutbox.Event) error {
    return myClient.Send(ctx, e.Topic, e.Payload)
})
```

**Several brokers at once.** Use `NewRouter`. Each event goes to the first route that matches it. If every target is a batch publisher, so is the router:

```go
pub := xoutbox.NewRouter(
    xoutbox.PrefixRoute("partner.", webhookPub),
    xoutbox.TopicRoute("audit", sqsPub),
    xoutbox.DefaultRoute(kafkaPub),
)
```

How `Event` fields map to each broker:

| Event | Kafka | NATS | RabbitMQ | Redis Stream | SQS / SNS | Pub/Sub | Webhook |
|---|---|---|---|---|---|---|---|
| `Topic` | topic | subject (+prefix) | routing key | stream (+prefix) | queue URL / topic ARN from config | topic | URL from config |
| `Key` | message key | `outbox-key` | `outbox-key` | `key` field | FIFO group ID + `outbox-key` | ordering key | `outbox-key` header |
| `ID` | `outbox-id` | `Nats-Msg-Id` | `MessageId` | `id` field | FIFO dedup ID + `outbox-id` | `outbox-id` | `webhook-id` |
| `Headers` | record headers | headers | headers | `headers` (JSON) | attributes* | attributes | HTTP headers |

\* SQS and SNS reject binary/empty bodies and allow at most 10 attributes. xoutbox base64-encodes such payloads (attribute `outbox-encoding`) and packs over-limit headers into one JSON attribute (`outbox-headers`), instead of dead-lettering the event.

**Error classification.** Every publisher marks errors that retrying can't fix as `Permanent`. Examples: oversized or invalid messages, invalid topics, and webhook statuses such as 400, 410, 413 or 422. Those events are dead-lettered immediately. Everything else is retried with backoff.

## Delivery guarantees and ordering

xoutbox gives you **at-least-once** delivery. An event is published twice if the broker accepts it but the worker dies (or loses its lease) before recording that. Make consumers idempotent, keyed on the event ID (`outbox-id` header, message ID, or `webhook-id`). NATS JetStream, SQS FIFO and SNS FIFO de-duplicate for you within their windows.

**Ordering.** Inside a batch, events sharing a `Key` are published one after another — batch publishers receive them in rounds of at most one event per key. If one fails, the rest of its group is put back without using an attempt. For strict ordering across retries and across workers, enable `WithOrdering()` on the store: an event is only claimed once every older event with the same key is published or dead-lettered. With strict ordering, a batch never holds two events with the same key, so batch publishers keep the guarantee too. Events with an empty key are never blocked.

## Worker configuration

| Option | Default | Description |
|---|---|---|
| `WithBatchSize(n)` | 100 | Events claimed per poll |
| `WithConcurrency(n)` | 8 | Parallel key groups when the publisher isn't a `BatchPublisher` |
| `WithPollInterval(d)` | 1s | Idle poll interval. A full batch re-polls immediately |
| `WithLease(d)` | max(30s, 3×publish timeout) | How long claimed rows stay locked to this worker. Never below 2× publish timeout |
| `WithPublishTimeout(d)` | 10s | Timeout per `Publish` / `PublishBatch` |
| `WithStoreTimeout(d)` | 30s | Timeout per store call (claim, mark, cleanup) |
| `WithBackoff(b)` | exp 1s→5m + jitter | `ExponentialBackoff(base, max)`, `ConstantBackoff(d)` or your own func |
| `WithCleanup(every, retention)` | 1m, keep forever | Housekeeping interval and how long published rows are kept |
| `WithWorkerID(id)` | host-pid-rand | Lease owner name; must be unique per worker |
| `WithLogger(l)` | `slog.Default()` | Structured logger |
| `WithHooks(h)` | none | `OnPublished`, `OnFailed`, `OnStoreError`, `OnBatch`. Additive: pass several |

`worker.RunOnce(ctx)` processes a single batch, which suits cron jobs, Lambdas and tests. Once events are claimed, their outcome is committed even if `ctx` is cancelled.

**Health checks.** `Health()` returns a snapshot for liveness and readiness probes:

```go
http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
    if !worker.Health().Healthy(2 * time.Minute) {
        http.Error(w, "outbox worker unhealthy", http.StatusServiceUnavailable)
    }
})
```

## Instant wake-up

`worker.Notify()` wakes a worker in the same process. To wake workers in **other processes** the moment a transaction commits, use PostgreSQL `LISTEN/NOTIFY`:

```go
store := postgres.New(db, postgres.WithNotify("outbox")) // Insert also runs pg_notify in your tx
worker := xoutbox.NewWorker(store, pub, xoutbox.WithPollInterval(30*time.Second))
go pgnotify.Listen(ctx, dsn, "outbox", worker.Notify)    // reconnects automatically
go worker.Run(ctx)
```

PostgreSQL delivers a notification only when the transaction commits, never on rollback. Notifications are a latency optimization: keep polling enabled (a long interval is fine) so nothing waits on a notification that was missed during a reconnect.

## Observability

**Prometheus:**

```go
m, err := xprom.NewMetrics(prometheus.DefaultRegisterer)
worker := xoutbox.NewWorker(store, pub, xoutbox.WithHooks(m.Hooks()))
prometheus.MustRegister(xprom.NewStatsCollector(store)) // once per outbox table
```

Exports `xoutbox_events_published_total{topic}`, `xoutbox_events_failed_total{topic,dead}`, `xoutbox_publish_lag_seconds{topic}`, `xoutbox_batch_duration_seconds`, `xoutbox_batch_events{result}`, `xoutbox_store_errors_total{op}`, `xoutbox_backlog_events{status}` and `xoutbox_backlog_oldest_due_seconds`. Use `WithoutTopicLabel()` if you have unbounded topics.

Suggested alerts: `xoutbox_backlog_oldest_due_seconds > 300` (delivery is stuck) and `increase(xoutbox_backlog_events{status="dead"}[1h]) > 0` (events were dead-lettered).

**OpenTelemetry:**

```go
evt = xotel.Inject(ctx, evt)                                    // when writing, inside the request span
pub = xotel.NewPublisher(pub, xotel.WithMessagingSystem("kafka")) // when relaying
```

Each publish becomes a PRODUCER span, child of the request that wrote the event. The span's context travels in the message headers (`traceparent`), so the consumer's trace continues from it.

**Logging:** every failure is logged with `event_id`, `topic`, `type`, `attempt`, `dead` and `retry_in`.

## Operations

```go
n, err := store.Requeue(ctx)            // replay every dead event
n, err := store.Requeue(ctx, id1, id2)  // replay specific events
st, err := store.Stats(ctx)             // Pending, Processing, Dead, OldestPending (lag of the oldest *due* event)
deleted, err := store.Cleanup(ctx, 24*time.Hour)
fmt.Println(store.SchemaSQL())          // DDL for your migration tool
```

```sql
-- inspect the dead-letter queue
SELECT id, topic, event_type, attempts, last_error, created_at FROM outbox WHERE status = 'dead';
```

## Schema

`store.Migrate(ctx)` creates the table and indexes idempotently. To manage them yourself, use `store.SchemaSQL()` or copy [`postgres/schema.sql`](postgres/schema.sql), [`mysql/schema.sql`](mysql/schema.sql) or [`sqlite/schema.sql`](sqlite/schema.sql) into your migrations (replace `{t}`/`{n}` with the table name).

All timestamps come from the **database clock**, so app-server clock skew and time zones don't matter. Table names are validated as SQL identifiers (PostgreSQL and MySQL accept `schema.table`).

**SQLite.** Open the database with a busy timeout and WAL, for example `file:app.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)`. Without them, concurrent writers fail with `SQLITE_BUSY`.

## Testing your code

`memstore` implements the full store contract in memory:

```go
store := memstore.New()
_ = store.Insert(ctx, evt)
worker := xoutbox.NewWorker(store, fakePublisher)
_, _ = worker.RunOnce(ctx)
dead := store.Records(xoutbox.StatusDead) // assert on outcomes
```

## Custom stores and publishers

Implement `xoutbox.Store` for another database, or `xoutbox.Publisher` / `xoutbox.BatchPublisher` for another broker. Then prove the store correct with the same conformance suite the built-in stores pass:

```go
func TestConformance(t *testing.T) {
    storetest.Run(t, storetest.Harness[*mystore.Store]{
        New:    func(t *testing.T, cfg storetest.Config) *mystore.Store { return mystore.New(...) },
        Insert: func(ctx context.Context, s *mystore.Store, evs ...xoutbox.Event) error { return s.Insert(ctx, evs...) },
    })
}
```

Publisher contract: return only after the broker has durably accepted the message, honor `ctx`, and wrap unrecoverable errors with `xoutbox.Permanent`.

## Production checklist

- **Make consumers idempotent** on the event ID.
- **Keep cleanup enabled** on at least one worker: it dead-letters events whose last lease expired and trims published rows.
- **Set a retention**, e.g. `WithCleanup(time.Minute, 72*time.Hour)`, so the table doesn't grow forever.
- **Size the lease** above your publish timeout; the defaults are safe. Increase `WithPublishTimeout` for slow brokers, and the lease follows.
- **Alert** on dead-lettered events and on `OldestPending` / `xoutbox_backlog_oldest_due_seconds`.
- **Use `WithOrdering()`** only where you need strict per-key order. It adds head-of-line blocking.
- **Kafka:** the default partitioner is FNV-1a hashing. If non-Go producers write the same topic and you need identical key → partition placement, configure a matching partitioner (see the package docs).
- **RabbitMQ:** unroutable messages are confirmed and dropped by the broker. Configure an alternate exchange if that matters. During a resource alarm, publishes fail fast and are retried.
- **Webhooks:** only statuses that no retry can fix (400, 405, 410, 413, 414, 415, 422, 501) dead-letter immediately. Everything else, including 401/403/404, is retried until the attempt limit, so set `WithMaxAttempts` to match how long a receiver may be down.
- **Redis Pub/Sub** is fire-and-forget. Use Streams (the default) for durability.

## Upgrading from v0.1

v1.0.0 has a few deliberate API changes. See [CHANGELOG.md](CHANGELOG.md) for the full list.

- `xoutbox.Meta(e)` → `xoutbox.MessageHeaders(e)`.
- `Failure.Err` → `Failure.Error`.
- Store types no longer embed the internal SQL base type. Every operation is still a method (`Insert`, `Claim`, `Requeue`, `Stats`, `Migrate`, ...), but internal helpers like `store.Q()` are gone.
- `Stats.OldestPending` now measures the lag of the oldest *due* event, so events scheduled in the future no longer inflate it.
- `WithHooks` is additive: calling it twice installs both sets of hooks.
- MySQL times are UTC (MySQL 8.0.13+). If your MySQL `time_zone` isn't UTC, events pending at the moment you upgrade are shifted by the offset once.

## Development

```bash
make test               # unit tests (integration tests skip without services)
make test-integration   # starts PostgreSQL, MySQL, Kafka, NATS, RabbitMQ, Redis and ElasticMQ via docker compose
make lint               # golangci-lint
```

## License

MIT
