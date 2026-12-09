// Package otel carries OpenTelemetry traces across the outbox, so a consumer's
// span joins the same trace as the request that wrote the event — even though
// the event sat in a table in between and was published by another process.
//
// Two steps:
//
//  1. When writing the event, inside the request's span, store the trace
//     context in the event's headers:
//
//     evt = xotel.Inject(ctx, evt)
//     store.Insert(ctx, tx, evt)
//
//  2. Wrap the publisher. Each publish then runs in a PRODUCER span that is a
//     child of the stored context, and the producer span's own context replaces
//     it in the message headers, so consumers continue from the send:
//
//     pub = xotel.NewPublisher(pub, xotel.WithMessagingSystem("kafka"))
//
// Every built-in publisher forwards event headers as message headers, so W3C
// traceparent / tracestate (and baggage, if your propagator carries it) reach
// consumers, whose own instrumentation extracts them as usual.
package otel

import (
	"context"
	"maps"

	"github.com/Ali127Dev/xoutbox"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const instrumentation = "github.com/Ali127Dev/xoutbox/otel"

// Option configures Inject and NewPublisher.
type Option func(*config)

type config struct {
	tp     trace.TracerProvider
	prop   propagation.TextMapPropagator
	system string
}

func newConfig(opts []Option) config {
	c := config{}
	for _, o := range opts {
		o(&c)
	}
	if c.tp == nil {
		c.tp = otel.GetTracerProvider()
	}
	if c.prop == nil {
		c.prop = otel.GetTextMapPropagator()
	}
	return c
}

// WithTracerProvider sets the tracer provider (default: the global one).
func WithTracerProvider(tp trace.TracerProvider) Option { return func(c *config) { c.tp = tp } }

// WithPropagator sets the propagator (default: the global one). Configure the
// global one with otel.SetTextMapPropagator(propagation.TraceContext{}) or a
// composite including it — the default global propagator propagates nothing.
func WithPropagator(p propagation.TextMapPropagator) Option { return func(c *config) { c.prop = p } }

// WithMessagingSystem sets the messaging.system span attribute
// ("kafka", "rabbitmq", "nats", "redis", ...).
func WithMessagingSystem(system string) Option { return func(c *config) { c.system = system } }

// Inject returns a copy of e whose headers carry the trace context of ctx. The
// original event's header map is not modified.
func Inject(ctx context.Context, e xoutbox.Event, opts ...Option) xoutbox.Event {
	c := newConfig(opts)
	h := make(map[string]string, len(e.Headers)+2)
	maps.Copy(h, e.Headers)
	c.prop.Inject(ctx, propagation.MapCarrier(h))
	e.Headers = h
	return e
}

// Extract returns ctx extended with the trace context stored in e's headers.
func Extract(ctx context.Context, e xoutbox.Event, opts ...Option) context.Context {
	return newConfig(opts).prop.Extract(ctx, propagation.MapCarrier(e.Headers))
}

// NewPublisher wraps p so every publish is traced. If p is a BatchPublisher, so
// is the result (one span per event).
func NewPublisher(p xoutbox.Publisher, opts ...Option) xoutbox.Publisher {
	c := newConfig(opts)
	tp := &publisher{next: p, cfg: c, tracer: c.tp.Tracer(instrumentation)}
	if bp, ok := p.(xoutbox.BatchPublisher); ok {
		return &batchPublisher{publisher: tp, next: bp}
	}
	return tp
}

type publisher struct {
	next   xoutbox.Publisher
	cfg    config
	tracer trace.Tracer
}

// start begins the producer span for e under the context stored in its headers
// (falling back to ctx's span), and returns e re-injected with the span's context.
func (p *publisher) start(ctx context.Context, e xoutbox.Event) (trace.Span, xoutbox.Event) {
	parent := p.cfg.prop.Extract(ctx, propagation.MapCarrier(e.Headers))
	attrs := []attribute.KeyValue{
		attribute.String("messaging.operation.type", "send"),
		attribute.String("messaging.operation.name", "send"),
		attribute.String("messaging.destination.name", e.Topic),
		attribute.String("messaging.message.id", e.ID),
		attribute.Int("xoutbox.attempt", e.Attempts),
	}
	if p.cfg.system != "" {
		attrs = append(attrs, attribute.String("messaging.system", p.cfg.system))
	}
	if e.Key != "" {
		attrs = append(attrs, attribute.String("xoutbox.key", e.Key))
	}
	if e.Type != "" {
		attrs = append(attrs, attribute.String("xoutbox.type", e.Type))
	}
	name := "send"
	if e.Topic != "" {
		name = "send " + e.Topic
	}
	spanCtx, span := p.tracer.Start(parent, name, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attrs...))
	return span, Inject(spanCtx, e, WithPropagator(p.cfg.prop))
}

func end(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(attribute.Bool("xoutbox.permanent", xoutbox.IsPermanent(err)))
	}
	span.End()
}

func (p *publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	span, e := p.start(ctx, e)
	// ctx keeps the worker's deadline; the span is added for clients that
	// instrument their own calls.
	err := p.next.Publish(trace.ContextWithSpan(ctx, span), e)
	end(span, err)
	return err
}

type batchPublisher struct {
	*publisher
	next xoutbox.BatchPublisher
}

func (p *batchPublisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	spans := make([]trace.Span, len(events))
	traced := make([]xoutbox.Event, len(events))
	for i, e := range events {
		spans[i], traced[i] = p.start(ctx, e)
	}
	errs := p.next.PublishBatch(ctx, traced)
	for i, span := range spans {
		var err error
		if i < len(errs) {
			err = errs[i]
		}
		end(span, err)
	}
	return errs
}
