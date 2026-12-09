package otel_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	xotel "github.com/Ali127Dev/xoutbox/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func setup() (*tracetest.SpanRecorder, []xotel.Option, trace.Tracer) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	opts := []xotel.Option{xotel.WithTracerProvider(tp), xotel.WithPropagator(propagation.TraceContext{}), xotel.WithMessagingSystem("kafka")}
	return rec, opts, tp.Tracer("test")
}

func TestTraceContinuesThroughOutbox(t *testing.T) {
	rec, opts, tracer := setup()

	// Request side: the event is written inside the request span.
	reqCtx, reqSpan := tracer.Start(context.Background(), "POST /orders")
	orig := xoutbox.NewEvent("orders", "order.created", nil).WithHeader("x", "y")
	evt := xotel.Inject(reqCtx, orig, opts...)
	reqSpan.End()
	if evt.Headers["traceparent"] == "" || orig.Headers["traceparent"] != "" {
		t.Fatalf("inject: %v (original %v)", evt.Headers, orig.Headers)
	}

	// Relay side: a different process, no span in ctx.
	var sent xoutbox.Event
	pub := xotel.NewPublisher(xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error { sent = e; return nil }), opts...)
	if err := pub.Publish(context.Background(), evt); err != nil {
		t.Fatal(err)
	}

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans %d", len(spans))
	}
	send := spans[1]
	if send.Name() != "send orders" || send.SpanKind() != trace.SpanKindProducer ||
		send.Parent().SpanID() != reqSpan.SpanContext().SpanID() ||
		send.SpanContext().TraceID() != reqSpan.SpanContext().TraceID() {
		t.Fatalf("send span %s kind=%v parent=%v", send.Name(), send.SpanKind(), send.Parent())
	}
	// The consumer continues from the producer span, not the request span.
	consumer := xotel.Extract(context.Background(), sent, opts...)
	if trace.SpanContextFromContext(consumer).SpanID() != send.SpanContext().SpanID() || sent.Headers["x"] != "y" {
		t.Fatalf("published headers %v", sent.Headers)
	}
}

type batch struct{}

func (batch) Publish(context.Context, xoutbox.Event) error { return nil }
func (batch) PublishBatch(_ context.Context, evs []xoutbox.Event) []error {
	errs := make([]error, len(evs))
	errs[1] = xoutbox.Permanent(errors.New("too big"))
	return errs
}

func TestBatchSpans(t *testing.T) {
	rec, opts, _ := setup()
	pub := xotel.NewPublisher(batch{}, opts...)
	bp, ok := pub.(xoutbox.BatchPublisher)
	if !ok {
		t.Fatal("wrapper must keep BatchPublisher")
	}
	errs := bp.PublishBatch(context.Background(), []xoutbox.Event{xoutbox.NewEvent("a", "x", nil), xoutbox.NewEvent("b", "x", nil)})
	spans := rec.Ended()
	if len(errs) != 2 || len(spans) != 2 || spans[0].Status().Code == codes.Error || spans[1].Status().Code != codes.Error {
		t.Fatalf("errs=%v spans=%d", errs, len(spans))
	}
	if _, ok := xotel.NewPublisher(xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { return nil })).(xoutbox.BatchPublisher); ok {
		t.Fatal("plain publisher must not become a BatchPublisher")
	}
}
