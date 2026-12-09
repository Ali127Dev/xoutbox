// Package rabbitmq publishes outbox events to RabbitMQ with publisher confirms,
// persistent delivery and automatic reconnection.
//
// While the broker blocks publishers (a memory or disk alarm, signalled with
// connection.blocked), publishes fail fast with ErrBlocked and are retried with
// the worker's backoff, instead of piling up in a socket the broker no longer
// reads. A publish never waits past its context's deadline.
//
// Unroutable messages are confirmed by the broker and silently dropped; configure
// an alternate-exchange on your exchange if that matters for you.
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Ali127Dev/xoutbox"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Config configures the publisher.
type Config struct {
	URL string
	// Exchange to publish to. Empty means the default exchange, where Event.Topic
	// is the destination queue name. Otherwise Event.Topic is the routing key.
	Exchange string
	// DefaultRoutingKey is used when Event.Topic is empty.
	DefaultRoutingKey string
	// AMQP optionally customises the connection (TLS, heartbeat, ...).
	AMQP *amqp.Config
}

// Publisher implements xoutbox.BatchPublisher. Safe for concurrent use.
type Publisher struct {
	cfg     Config
	sem     chan struct{} // guards ch and dialing; acquired with a context
	conn    atomic.Pointer[amqp.Connection]
	ch      *amqp.Channel
	blocked atomic.Bool
	closed  atomic.Bool
}

var _ xoutbox.BatchPublisher = (*Publisher)(nil)

// ErrNack is returned when the broker negatively acknowledges a message (or the
// channel closed before confirming it). It is retried.
var ErrNack = errors.New("rabbitmq: message nacked by broker")

// ErrClosed is returned by a Publisher after Close.
var ErrClosed = errors.New("rabbitmq: publisher closed")

// ErrBlocked is returned while the broker blocks publishing connections
// (resource alarm). It is retried.
var ErrBlocked = errors.New("rabbitmq: connection blocked by broker (resource alarm)")

// New dials the broker and opens a confirm-mode channel.
func New(cfg Config) (*Publisher, error) {
	p := &Publisher{cfg: cfg, sem: make(chan struct{}, 1)}
	p.sem <- struct{}{}
	defer func() { <-p.sem }()
	if _, err := p.channel(); err != nil {
		return nil, err
	}
	return p, nil
}

// channel returns a live confirm channel, reconnecting if needed. sem must be held.
func (p *Publisher) channel() (*amqp.Channel, error) {
	if p.closed.Load() {
		return nil, ErrClosed
	}
	if p.ch != nil && !p.ch.IsClosed() {
		return p.ch, nil
	}
	conn := p.conn.Load()
	if conn == nil || conn.IsClosed() {
		var err error
		if p.cfg.AMQP != nil {
			conn, err = amqp.DialConfig(p.cfg.URL, *p.cfg.AMQP)
		} else {
			conn, err = amqp.Dial(p.cfg.URL)
		}
		if err != nil {
			return nil, fmt.Errorf("rabbitmq: dial: %w", err)
		}
		p.blocked.Store(false)
		blocks := conn.NotifyBlocked(make(chan amqp.Blocking, 4))
		go func() {
			for b := range blocks { // closed when the connection closes
				p.blocked.Store(b.Active)
			}
		}()
		p.conn.Store(conn)
		if p.closed.Load() { // Close raced with the dial
			_ = conn.Close()
			return nil, ErrClosed
		}
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("rabbitmq: channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("rabbitmq: confirm mode: %w", err)
	}
	p.ch = ch
	return ch, nil
}

func (p *Publisher) send(ctx context.Context, ch *amqp.Channel, e xoutbox.Event) (*amqp.DeferredConfirmation, error) {
	rk, err := xoutbox.ResolveTopic(e, p.cfg.DefaultRoutingKey)
	if err != nil {
		return nil, err
	}
	meta := xoutbox.MessageHeaders(e)
	headers := make(amqp.Table, len(meta))
	for k, v := range meta {
		headers[k] = v
	}
	return ch.PublishWithDeferredConfirmWithContext(ctx, p.cfg.Exchange, rk, false, false, amqp.Publishing{
		MessageId:    e.ID,
		Type:         e.Type,
		ContentType:  e.Headers["content-type"],
		DeliveryMode: amqp.Persistent,
		Timestamp:    e.CreatedAt,
		Headers:      headers,
		Body:         e.Payload,
	})
}

func wait(ctx context.Context, dc *amqp.DeferredConfirmation) error {
	ok, err := dc.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNack
	}
	return nil
}

// Publish publishes one message and waits for its confirm.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	return p.PublishBatch(ctx, []xoutbox.Event{e})[0]
}

// PublishBatch publishes all messages, then waits for every confirm.
func (p *Publisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	fail := func(err error) []error {
		errs := make([]error, len(events))
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	if p.closed.Load() {
		return fail(ErrClosed)
	}
	if p.blocked.Load() {
		return fail(ErrBlocked)
	}
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return fail(ctx.Err())
	}

	// amqp091 checks ctx only before writing; a write to a connection the
	// broker stopped reading can block indefinitely. Write in the background
	// and stop waiting at the deadline — the goroutine keeps the semaphore
	// until the write returns (Close unblocks it by closing the connection).
	type sent struct {
		dcs  []*amqp.DeferredConfirmation
		errs []error
		err  error
	}
	done := make(chan sent, 1)
	go func() {
		defer func() { <-p.sem }()
		r := sent{dcs: make([]*amqp.DeferredConfirmation, len(events)), errs: make([]error, len(events))}
		ch, err := p.channel()
		if err != nil {
			r.err = err
		} else {
			for i, e := range events {
				r.dcs[i], r.errs[i] = p.send(ctx, ch, e)
			}
		}
		done <- r
	}()

	var r sent
	select {
	case r = <-done:
	case <-ctx.Done():
		return fail(ctx.Err())
	}
	if r.err != nil {
		return fail(r.err)
	}
	for i := range events {
		if r.errs[i] == nil && r.dcs[i] != nil {
			r.errs[i] = wait(ctx, r.dcs[i])
		}
	}
	return r.errs
}

// Close closes the connection (unblocking any write stuck on it). Later
// publishes fail with ErrClosed instead of silently reconnecting. Close is
// idempotent.
func (p *Publisher) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	if conn := p.conn.Load(); conn != nil && !conn.IsClosed() {
		return conn.CloseDeadline(time.Now().Add(5 * time.Second))
	}
	return nil
}
