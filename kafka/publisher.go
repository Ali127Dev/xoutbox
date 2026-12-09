// Package kafka publishes outbox events to Apache Kafka using IBM/sarama.
//
// Partitioning: NewSaramaConfig hashes Event.Key with sarama's FNV-1a
// partitioner. If Java/librdkafka producers write the same topic and you need
// identical key→partition placement, set
// cfg.Producer.Partitioner = sarama.NewCustomHashPartitioner(murmur2) with a
// murmur2 implementation, or use sarama.NewConsistentCRCHashPartitioner to match
// librdkafka's "consistent" partitioner.
package kafka

import (
	"context"
	"errors"
	"slices"

	"github.com/Ali127Dev/xoutbox"
	"github.com/IBM/sarama"
)

// Config configures the publisher.
type Config struct {
	Brokers []string
	// DefaultTopic is used when Event.Topic is empty.
	DefaultTopic string
	// Sarama overrides the producer config. Nil uses NewSaramaConfig().
	// Producer.Return.Successes is always forced to true.
	Sarama *sarama.Config
}

// NewSaramaConfig returns a durable producer config: acks=all, idempotent,
// ordered retries and hash partitioning by Event.Key.
func NewSaramaConfig() *sarama.Config {
	c := sarama.NewConfig()
	c.Producer.RequiredAcks = sarama.WaitForAll
	c.Producer.Idempotent = true
	c.Net.MaxOpenRequests = 1
	c.Producer.Retry.Max = 10
	c.Producer.Return.Successes = true
	c.Producer.Return.Errors = true
	c.Producer.Partitioner = sarama.NewHashPartitioner
	return c
}

// Publisher implements xoutbox.BatchPublisher.
type Publisher struct {
	producer sarama.SyncProducer
	topic    string
}

var _ xoutbox.BatchPublisher = (*Publisher)(nil)

// New creates a publisher with its own producer. Call Close when done.
func New(cfg Config) (*Publisher, error) {
	sc := cfg.Sarama
	if sc == nil {
		sc = NewSaramaConfig()
	}
	sc.Producer.Return.Successes = true
	sc.Producer.Return.Errors = true
	p, err := sarama.NewSyncProducer(cfg.Brokers, sc)
	if err != nil {
		return nil, err
	}
	return &Publisher{producer: p, topic: cfg.DefaultTopic}, nil
}

// NewFromProducer wraps an existing SyncProducer. Close does close it. The
// producer must be configured with Producer.Return.Successes = true.
func NewFromProducer(p sarama.SyncProducer, defaultTopic string) *Publisher {
	return &Publisher{producer: p, topic: defaultTopic}
}

func (p *Publisher) message(e xoutbox.Event) (*sarama.ProducerMessage, error) {
	topic, err := xoutbox.ResolveTopic(e, p.topic)
	if err != nil {
		return nil, err
	}
	meta := xoutbox.MessageHeaders(e)
	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	slices.Sort(keys) // deterministic header order
	headers := make([]sarama.RecordHeader, 0, len(meta))
	for _, k := range keys {
		headers = append(headers, sarama.RecordHeader{Key: []byte(k), Value: []byte(meta[k])})
	}
	m := &sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(e.Payload), Headers: headers}
	if !e.CreatedAt.IsZero() {
		m.Timestamp = e.CreatedAt
	}
	if e.Key != "" {
		m.Key = sarama.StringEncoder(e.Key)
	}
	return m, nil
}

// Publish sends one message and waits for the broker's acknowledgement.
//
// sarama's SyncProducer cannot be cancelled, so the send runs in the background
// and Publish returns as soon as ctx is done. A send abandoned that way may
// still be delivered later; the event is then retried and possibly delivered
// twice, which at-least-once consumers must tolerate anyway. Without this, a
// slow cluster could hold a publish past the worker's lease.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m, err := p.message(e)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := p.producer.SendMessage(m)
		done <- err
	}()
	select {
	case err := <-done:
		return classify(err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PublishBatch sends all messages in one SendMessages call and maps each
// broker error back to its event. Cancellation behaves as in Publish.
func (p *Publisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	errs := make([]error, len(events))
	if err := ctx.Err(); err != nil {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	msgs := make([]*sarama.ProducerMessage, 0, len(events))
	idx := make(map[*sarama.ProducerMessage]int, len(events))
	for i, e := range events {
		m, err := p.message(e)
		if err != nil {
			errs[i] = err
			continue
		}
		msgs = append(msgs, m)
		idx[m] = i
	}
	if len(msgs) == 0 {
		return errs
	}

	done := make(chan error, 1)
	go func() { done <- p.producer.SendMessages(msgs) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		for _, i := range idx {
			errs[i] = ctx.Err()
		}
		return errs
	}
	if err == nil {
		return errs
	}
	var pe sarama.ProducerErrors
	if errors.As(err, &pe) {
		for _, x := range pe {
			if i, ok := idx[x.Msg]; ok {
				errs[i] = classify(x.Err)
			}
		}
		return errs
	}
	for _, i := range idx {
		errs[i] = classify(err)
	}
	return errs
}

// classify marks errors that retrying cannot fix as permanent.
func classify(err error) error {
	var cfgErr sarama.ConfigurationError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &cfgErr):
		// Raised client-side for a message above Producer.MaxMessageBytes,
		// before anything is sent; retrying cannot change the outcome.
		return xoutbox.Permanent(err)
	case errors.Is(err, sarama.ErrMessageSizeTooLarge),
		errors.Is(err, sarama.ErrMessageSetSizeTooLarge),
		errors.Is(err, sarama.ErrInvalidMessage),
		errors.Is(err, sarama.ErrInvalidRecord),
		errors.Is(err, sarama.ErrInvalidTopic):
		return xoutbox.Permanent(err)
	}
	return err
}

// Close closes the underlying producer.
func (p *Publisher) Close() error { return p.producer.Close() }
