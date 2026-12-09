package xoutbox_test

import (
	"context"
	"fmt"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/memstore"
)

func Example() {
	ctx := context.Background()

	// In production: postgres.New(db), mysql.New(db) or sqlite.New(db), and
	// store.Insert(ctx, tx, evt) inside your business transaction.
	store := memstore.New()

	evt, _ := xoutbox.NewJSONEvent("orders", "order.created", map[string]any{"id": 42})
	_ = store.Insert(ctx, evt.WithKey("customer-7"))

	// In production: kafka.New(...), nats.New(js), sqs.New(client, cfg), ...
	pub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
		fmt.Printf("%s %s key=%s %s\n", e.Topic, e.Type, e.Key, e.Payload)
		return nil
	})

	worker := xoutbox.NewWorker(store, pub, xoutbox.WithPollInterval(time.Second))
	_, _ = worker.RunOnce(ctx) // in production: go worker.Run(ctx)
	// Output: orders order.created key=customer-7 {"id":42}
}

func ExampleNewRouter() {
	kafkaPub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
		fmt.Println("kafka:", e.Topic)
		return nil
	})
	webhookPub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
		fmt.Println("webhook:", e.Topic)
		return nil
	})
	pub := xoutbox.NewRouter(
		xoutbox.PrefixRoute("partner.", webhookPub),
		xoutbox.DefaultRoute(kafkaPub),
	)
	_ = pub.Publish(context.Background(), xoutbox.NewEvent("partner.invoice", "x", nil))
	_ = pub.Publish(context.Background(), xoutbox.NewEvent("orders", "x", nil))
	// Output:
	// webhook: partner.invoice
	// kafka: orders
}
