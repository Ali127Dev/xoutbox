package sqs_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	xsqs "github.com/Ali127Dev/xoutbox/sqs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// XOUTBOX_SQS_ENDPOINT=http://localhost:9324 (ElasticMQ)
func client(t *testing.T) *sqs.Client {
	t.Helper()
	endpoint := os.Getenv("XOUTBOX_SQS_ENDPOINT")
	if endpoint == "" {
		t.Skip("XOUTBOX_SQS_ENDPOINT not set")
	}
	return sqs.New(sqs.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider("x", "x", ""),
	})
}

func createQueue(t *testing.T, c *sqs.Client, name string, fifo bool) string {
	t.Helper()
	attrs := map[string]string{}
	if fifo {
		attrs["FifoQueue"] = "true"
	}
	out, err := c.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: aws.String(name), Attributes: attrs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = c.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: out.QueueUrl}) })
	return *out.QueueUrl
}

func receive(t *testing.T, c *sqs.Client, url string, n int) []types.Message {
	t.Helper()
	var out []types.Message
	for range 10 {
		res, err := c.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
			MessageAttributeNames: []string{"All"}, MessageSystemAttributeNames: []types.MessageSystemAttributeName{"All"},
		})
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, res.Messages...)
		if len(out) >= n {
			break
		}
	}
	return out
}

func TestStandardQueue(t *testing.T) {
	c := client(t)
	url := createQueue(t, c, "xoutbox-"+xoutbox.NewID()[24:], false)
	p := xsqs.New(c, xsqs.Config{QueueURL: url})
	ctx := context.Background()

	e := xoutbox.NewEvent("orders", "order.created", []byte(`{"id":1}`)).WithKey("k").WithHeader("trace", "abc")
	if err := p.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	batch := make([]xoutbox.Event, 23) // spans three SendMessageBatch calls
	for i := range batch {
		batch[i] = xoutbox.NewEvent("orders", "x", []byte(fmt.Sprint(i)))
	}
	batch[5].Payload = []byte{0xff, 0x00} // binary
	batch[6].Payload = nil                // empty
	for i := range 12 {                   // too many headers
		batch[7] = batch[7].WithHeader(fmt.Sprint("h", i), "v")
	}
	for i, err := range p.PublishBatch(ctx, batch) {
		if err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
	}

	msgs := receive(t, c, url, 24)
	if len(msgs) != 24 {
		t.Fatalf("received %d", len(msgs))
	}
	byID := map[string]types.Message{}
	for _, m := range msgs {
		if a, ok := m.MessageAttributes[xoutbox.HeaderID]; ok {
			byID[*a.StringValue] = m
		} else {
			byID["packed"] = m
		}
	}
	m := byID[e.ID]
	if *m.Body != `{"id":1}` || *m.MessageAttributes["trace"].StringValue != "abc" || *m.MessageAttributes[xoutbox.HeaderKey].StringValue != "k" {
		t.Fatalf("message %+v", m)
	}
	bin := byID[batch[5].ID]
	if *bin.MessageAttributes["outbox-encoding"].StringValue != "base64" || *bin.Body != base64.StdEncoding.EncodeToString([]byte{0xff, 0x00}) {
		t.Fatalf("binary %+v", bin)
	}
	if *byID[batch[6].ID].MessageAttributes["outbox-encoding"].StringValue != "empty" {
		t.Fatal("empty payload not flagged")
	}
	if _, ok := byID["packed"].MessageAttributes["outbox-headers"]; !ok {
		t.Fatal("over-limit headers not packed")
	}
}

func TestFIFOQueueDeduplicates(t *testing.T) {
	c := client(t)
	url := createQueue(t, c, "xoutbox-"+xoutbox.NewID()[24:]+".fifo", true)
	p := xsqs.New(c, xsqs.Config{QueueURLFor: func(xoutbox.Event) (string, error) { return url, nil }})
	ctx := context.Background()
	e := xoutbox.NewEvent("t", "x", []byte("once")).WithKey("cust-1")
	for range 2 { // a redelivery after a crash
		if err := p.Publish(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	for _, err := range p.PublishBatch(ctx, []xoutbox.Event{e, xoutbox.NewEvent("t", "y", []byte("unkeyed"))}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	msgs := receive(t, c, url, 2)
	if len(msgs) != 2 {
		t.Fatalf("FIFO dedup: received %d, want 2", len(msgs))
	}
	for _, m := range msgs {
		if *m.Body == "once" && m.Attributes["MessageGroupId"] != "cust-1" {
			t.Fatalf("group id %v", m.Attributes)
		}
	}
}

func TestNoQueueIsPermanent(t *testing.T) {
	p := xsqs.New(fakeAPI{}, xsqs.Config{})
	if err := p.Publish(context.Background(), xoutbox.NewEvent("t", "x", nil)); !xoutbox.IsPermanent(err) {
		t.Fatalf("err = %v", err)
	}
}

type fakeAPI struct{ *sqs.Client }
