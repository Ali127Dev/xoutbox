package gcppubsub_test

import (
	"context"
	"strings"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/gcppubsub"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func setup(t *testing.T) (*pstest.Server, *pubsub.Client) {
	t.Helper()
	srv := pstest.NewServer()
	t.Cleanup(func() { _ = srv.Close() })
	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client, err := pubsub.NewClient(context.Background(), "proj", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	for _, name := range []string{"orders", "audit"} {
		if _, err := client.TopicAdminClient.CreateTopic(context.Background(), &pubsubpb.Topic{Name: "projects/proj/topics/" + name}); err != nil {
			t.Fatal(err)
		}
	}
	return srv, client
}

func TestPublish(t *testing.T) {
	srv, client := setup(t)
	p := gcppubsub.New(client, gcppubsub.Config{DefaultTopic: "audit", Ordering: true})
	ctx := context.Background()

	e := xoutbox.NewEvent("orders", "order.created", []byte("one")).WithKey("cust-1").WithHeader("trace", "abc")
	if err := p.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	for _, err := range p.PublishBatch(ctx, []xoutbox.Event{xoutbox.NewEvent("", "x", nil), xoutbox.NewEvent("orders", "y", nil)}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	msgs := srv.Messages()
	if len(msgs) != 3 {
		t.Fatalf("messages %d", len(msgs))
	}
	var found bool
	for _, m := range msgs {
		if m.Attributes[xoutbox.HeaderID] == e.ID {
			found = true
			if string(m.Data) != "one" || m.OrderingKey != "cust-1" || m.Attributes["trace"] != "abc" ||
				!strings.HasSuffix(m.Topic, "/orders") {
				t.Fatalf("message %+v", m)
			}
		}
	}
	if !found {
		t.Fatal("event not published")
	}

	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, e); err == nil {
		t.Fatal("publish after Close must fail")
	}
}

func TestMissingTopicIsRetryable(t *testing.T) {
	_, client := setup(t)
	p := gcppubsub.New(client, gcppubsub.Config{})
	defer p.Close()
	if err := p.Publish(context.Background(), xoutbox.NewEvent("", "x", nil)); !xoutbox.IsPermanent(err) {
		t.Fatalf("no topic must be permanent: %v", err)
	}
	err := p.Publish(context.Background(), xoutbox.NewEvent("does-not-exist", "x", nil))
	if err == nil || xoutbox.IsPermanent(err) {
		t.Fatalf("missing topic (may be created later) must be retryable: %v", err)
	}
}

func TestOrderingKeyResumesAfterFailure(t *testing.T) {
	_, client := setup(t)
	p := gcppubsub.New(client, gcppubsub.Config{Ordering: true})
	defer p.Close()
	ctx := context.Background()
	// Fails (topic missing) — the client pauses key "k" for this topic...
	if err := p.Publish(ctx, xoutbox.NewEvent("late", "x", nil).WithKey("k")); err == nil {
		t.Fatal("expected failure")
	}
	if _, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: "projects/proj/topics/late"}); err != nil {
		t.Fatal(err)
	}
	// ...and the retry must not be rejected with ErrPublishingPaused.
	if err := p.Publish(ctx, xoutbox.NewEvent("late", "x", nil).WithKey("k")); err != nil {
		t.Fatalf("retry after resume: %v", err)
	}
}
