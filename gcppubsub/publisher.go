// Package gcppubsub publishes outbox events to Google Cloud Pub/Sub.
//
// Event.Topic is the Pub/Sub topic ID (or full "projects/p/topics/t" name),
// Payload the message data, and MessageHeaders the message attributes.
// Event.Key becomes the ordering key when ordering is enabled: Pub/Sub then
// delivers same-key messages in order to subscriptions created with message
// ordering.
//
// When a publish with an ordering key fails, the Pub/Sub client pauses that key
// and rejects every later publish for it until resumed. The publisher resumes
// the key automatically after reporting the failure, so the worker's retry —
// which preserves order — goes through.
package gcppubsub

import (
	"context"
	"errors"
	"sync"

	"cloud.google.com/go/pubsub/v2"
	"github.com/Ali127Dev/xoutbox"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config configures the publisher.
type Config struct {
	// DefaultTopic is used when Event.Topic is empty.
	DefaultTopic string
	// Ordering enables ordering keys from Event.Key. The topic's subscriptions
	// must be created with message ordering for it to take effect.
	Ordering bool
	// Settings, if set, overrides the client's publish settings (batching,
	// flow control, ...) for every topic.
	Settings *pubsub.PublishSettings
}

// Publisher implements xoutbox.BatchPublisher. Safe for concurrent use.
type Publisher struct {
	client *pubsub.Client
	cfg    Config

	mu     sync.Mutex
	topics map[string]*pubsub.Publisher
	closed bool
}

var _ xoutbox.BatchPublisher = (*Publisher)(nil)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("gcppubsub: publisher closed")

// New creates a publisher on client. Close stops the per-topic publishers but
// does not close client.
func New(client *pubsub.Client, cfg Config) *Publisher {
	if client == nil {
		panic("xoutbox/gcppubsub: nil client")
	}
	return &Publisher{client: client, cfg: cfg, topics: map[string]*pubsub.Publisher{}}
}

func (p *Publisher) topic(name string) (*pubsub.Publisher, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	t, ok := p.topics[name]
	if !ok {
		t = p.client.Publisher(name)
		if p.cfg.Settings != nil {
			t.PublishSettings = *p.cfg.Settings
		}
		t.EnableMessageOrdering = p.cfg.Ordering
		p.topics[name] = t
	}
	return t, nil
}

type pending struct {
	t   *pubsub.Publisher
	key string
	res *pubsub.PublishResult
}

func (p *Publisher) send(ctx context.Context, e xoutbox.Event) (pending, error) {
	name, err := xoutbox.ResolveTopic(e, p.cfg.DefaultTopic)
	if err != nil {
		return pending{}, err
	}
	t, err := p.topic(name)
	if err != nil {
		return pending{}, err
	}
	msg := &pubsub.Message{Data: e.Payload, Attributes: xoutbox.MessageHeaders(e)}
	if p.cfg.Ordering {
		msg.OrderingKey = e.Key
	}
	return pending{t: t, key: msg.OrderingKey, res: t.Publish(ctx, msg)}, nil
}

func (p *Publisher) wait(ctx context.Context, pd pending) error {
	_, err := pd.res.Get(ctx)
	if err != nil && pd.key != "" {
		pd.t.ResumePublish(pd.key)
	}
	return classify(err)
}

// Publish publishes one message and waits for the server's acknowledgement.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	pd, err := p.send(ctx, e)
	if err != nil {
		return err
	}
	return p.wait(ctx, pd)
}

// PublishBatch hands every message to the client's batching publisher first,
// then waits for each acknowledgement.
func (p *Publisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	errs := make([]error, len(events))
	pds := make([]pending, len(events))
	for i, e := range events {
		pds[i], errs[i] = p.send(ctx, e)
	}
	for i, pd := range pds {
		if errs[i] == nil {
			errs[i] = p.wait(ctx, pd)
		}
	}
	return errs
}

// Close flushes and stops every topic publisher. Later publishes fail with
// ErrClosed. It does not close the underlying client.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	for _, t := range p.topics {
		t.Stop()
	}
	return nil
}

// classify marks errors that retrying cannot fix as permanent.
func classify(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pubsub.ErrOversizedMessage) {
		return xoutbox.Permanent(err)
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange:
		return xoutbox.Permanent(err)
	}
	return err
}
