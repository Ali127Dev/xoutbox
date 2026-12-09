package kafka_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/kafka"
	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

func TestPublishMapsErrors(t *testing.T) {
	mp := mocks.NewSyncProducer(t, nil)
	mp.ExpectSendMessageAndSucceed()
	mp.ExpectSendMessageAndFail(sarama.ErrMessageSizeTooLarge)
	mp.ExpectSendMessageAndFail(sarama.ErrNotLeaderForPartition)
	p := kafka.NewFromProducer(mp, "default")
	ctx := context.Background()

	if err := p.Publish(ctx, xoutbox.NewEvent("", "x", nil).WithKey("k")); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, xoutbox.NewEvent("t", "x", nil)); !xoutbox.IsPermanent(err) {
		t.Fatalf("oversized message must be permanent, got %v", err)
	}
	if err := p.Publish(ctx, xoutbox.NewEvent("t", "x", nil)); err == nil || xoutbox.IsPermanent(err) {
		t.Fatalf("leader change must be retryable, got %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNoTopicIsPermanent(t *testing.T) {
	p := kafka.NewFromProducer(mocks.NewSyncProducer(t, nil), "")
	if err := p.Publish(context.Background(), xoutbox.NewEvent("", "x", nil)); !errors.Is(err, xoutbox.ErrNoTopic) {
		t.Fatalf("err = %v", err)
	}
	errs := p.PublishBatch(context.Background(), []xoutbox.Event{xoutbox.NewEvent("", "x", nil)})
	if !errors.Is(errs[0], xoutbox.ErrNoTopic) {
		t.Fatalf("batch err = %v", errs[0])
	}
}

// slowProducer never returns until released, like a stuck cluster.
type slowProducer struct {
	sarama.SyncProducer
	release chan struct{}
}

func (s slowProducer) SendMessage(*sarama.ProducerMessage) (int32, int64, error) {
	<-s.release
	return 0, 0, nil
}

func (s slowProducer) SendMessages([]*sarama.ProducerMessage) error {
	<-s.release
	return nil
}

func TestPublishHonorsContext(t *testing.T) {
	sp := slowProducer{release: make(chan struct{})}
	defer close(sp.release)
	p := kafka.NewFromProducer(sp, "t")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Publish(ctx, xoutbox.NewEvent("", "x", nil)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	for _, err := range p.PublishBatch(ctx, []xoutbox.Event{xoutbox.NewEvent("", "x", nil)}) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("batch err = %v", err)
		}
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("publish did not return on context deadline")
	}
}

// perMessageProducer fails the messages whose Value is "bad" the way the real
// SyncProducer reports partial failures: as sarama.ProducerErrors.
type perMessageProducer struct{ sarama.SyncProducer }

func (perMessageProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	var errs sarama.ProducerErrors
	for _, m := range msgs {
		if b, _ := m.Value.Encode(); string(b) == "bad" {
			errs = append(errs, &sarama.ProducerError{Msg: m, Err: sarama.ErrInvalidTopic})
		}
	}
	if len(errs) > 0 {
		return errs
	}
	return nil
}

func TestBatchMapsPerMessageErrors(t *testing.T) {
	p := kafka.NewFromProducer(perMessageProducer{}, "t")
	errs := p.PublishBatch(context.Background(), []xoutbox.Event{
		xoutbox.NewEvent("", "a", []byte("ok")), xoutbox.NewEvent("", "b", []byte("bad")), xoutbox.NewEvent("", "c", []byte("ok")),
	})
	if errs[0] != nil || !xoutbox.IsPermanent(errs[1]) || errs[2] != nil {
		t.Fatalf("errs = %v", errs)
	}
}

// XOUTBOX_KAFKA_BROKERS=localhost:9092
func TestPublisherIntegration(t *testing.T) {
	brokers := os.Getenv("XOUTBOX_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("XOUTBOX_KAFKA_BROKERS not set")
	}
	topic := "xoutbox-test-" + xoutbox.NewID()[24:]
	p, err := kafka.New(kafka.Config{Brokers: []string{brokers}, DefaultTopic: topic})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx := context.Background()
	e := xoutbox.NewEvent("", "order.created", []byte("one")).WithKey("k").WithHeader("trace", "abc")
	if err := p.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	for _, err := range p.PublishBatch(ctx, []xoutbox.Event{xoutbox.NewEvent("", "x", nil), xoutbox.NewEvent("", "y", nil)}) {
		if err != nil {
			t.Fatal(err)
		}
	}

	c, err := sarama.NewConsumer([]string{brokers}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	parts, err := c.Partitions(topic)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range parts {
		pc, err := c.ConsumePartition(topic, part, sarama.OffsetOldest)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case m := <-pc.Messages():
			if string(m.Value) != "one" || string(m.Key) != "k" {
				continue
			}
			h := map[string]string{}
			for _, rh := range m.Headers {
				h[string(rh.Key)] = string(rh.Value)
			}
			if h[xoutbox.HeaderID] != e.ID || h[xoutbox.HeaderType] != "order.created" || h["trace"] != "abc" {
				t.Fatalf("headers %v", h)
			}
			_ = pc.Close()
			return
		case <-time.After(10 * time.Second):
		}
		_ = pc.Close()
	}
	t.Fatal("published message not found")
}

// TestOversizedMessageIsPermanent checks sarama's client-side size check.
func TestOversizedMessageIsPermanent(t *testing.T) {
	brokers := os.Getenv("XOUTBOX_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("XOUTBOX_KAFKA_BROKERS not set")
	}
	p, err := kafka.New(kafka.Config{Brokers: []string{brokers}, DefaultTopic: "xoutbox-big"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	big := xoutbox.NewEvent("", "x", make([]byte, 2<<20))
	if err := p.Publish(context.Background(), big); !xoutbox.IsPermanent(err) {
		t.Fatalf("oversized publish: %v", err)
	}
	if errs := p.PublishBatch(context.Background(), []xoutbox.Event{big}); !xoutbox.IsPermanent(errs[0]) {
		t.Fatalf("oversized batch: %v", errs[0])
	}
}
