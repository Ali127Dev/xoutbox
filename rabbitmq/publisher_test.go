package rabbitmq_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

// XOUTBOX_RABBITMQ_URL=amqp://guest:guest@localhost:5672/
func TestPublisher(t *testing.T) {
	url := os.Getenv("XOUTBOX_RABBITMQ_URL")
	if url == "" {
		t.Skip("XOUTBOX_RABBITMQ_URL not set")
	}
	queue := "xoutbox-test-" + xoutbox.NewID()[24:]
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(queue, false, true, true, false, nil); err != nil {
		t.Fatal(err)
	}

	p, err := rabbitmq.New(rabbitmq.Config{URL: url, DefaultRoutingKey: queue})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx := context.Background()
	e := xoutbox.NewEvent("", "order.created", []byte("a")).WithHeader("trace", "abc")
	if err := p.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	for _, err := range p.PublishBatch(ctx, []xoutbox.Event{xoutbox.NewEvent("", "x", nil), xoutbox.NewEvent("", "y", nil)}) {
		if err != nil {
			t.Fatal(err)
		}
	}

	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-deliveries:
		if string(d.Body) != "a" || d.MessageId != e.ID || d.Type != "order.created" ||
			d.DeliveryMode != amqp.Persistent || d.Headers["trace"] != "abc" || d.Headers[xoutbox.HeaderID] != e.ID {
			t.Fatalf("delivery %+v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("message not delivered")
	}

	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal("Close must be idempotent")
	}
	if err := p.Publish(ctx, xoutbox.NewEvent("", "x", nil)); !errors.Is(err, rabbitmq.ErrClosed) {
		t.Fatalf("publish after close = %v", err)
	}
}
