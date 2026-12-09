// Package xoutbox implements the transactional outbox pattern: write events in
// the same database transaction as your business data, and a Worker relays them
// to a message broker with at-least-once delivery, crash recovery, retries with
// backoff, dead-lettering and optional strict per-key ordering.
//
// # Pieces
//
//   - Event: what you write (topic, key, type, payload, headers).
//   - Store: the outbox table. Built-in: postgres, mysql, sqlite, memstore.
//     Every store passes the storetest conformance suite.
//   - Publisher / BatchPublisher: delivers events. Built-in: kafka, nats,
//     rabbitmq, redis, sqs, sns, gcppubsub, webhook; NewRouter combines several.
//   - Worker: claims due events with a lease, publishes them, and records the
//     outcome. Run any number of workers in any number of processes.
//
// # Guarantees
//
// Delivery is at-least-once: an event can be published twice if the broker
// accepts it but the worker dies before recording that. Consumers should
// de-duplicate on the event ID (the HeaderID header / broker message ID); NATS
// JetStream, SQS/SNS FIFO and webhook receivers using webhook-id do it for you.
//
// Events that share a Key are published in insertion order within a batch, and
// the rest of a key's batch is held back when one fails. For order across
// retries and across workers, enable strict ordering on the store
// (postgres.WithOrdering and friends): an event is only claimed once every older
// event with the same key is published or dead-lettered.
//
// # Operations
//
// Workers report Health for probes, accept Hooks for metrics (package
// prometheus) and tracing (package otel), and expose Stats on every store for
// backlog alerts. Dead-lettered events are requeued with the store's Requeue.
package xoutbox
