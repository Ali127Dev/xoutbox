package sns_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	xsns "github.com/Ali127Dev/xoutbox/sns"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/smithy-go"
)

// fake records calls and fails entries whose message is "bad" / "retry".
type fake struct {
	mu      sync.Mutex
	single  []*sns.PublishInput
	batches []*sns.PublishBatchInput
	tooLong bool
}

func (f *fake) Publish(_ context.Context, in *sns.PublishInput, _ ...func(*sns.Options)) (*sns.PublishOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.single = append(f.single, in)
	if *in.Message == "bad" {
		return nil, &smithy.GenericAPIError{Code: "InvalidParameter", Message: "bad"}
	}
	return &sns.PublishOutput{}, nil
}

func (f *fake) PublishBatch(_ context.Context, in *sns.PublishBatchInput, _ ...func(*sns.Options)) (*sns.PublishBatchOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tooLong {
		return nil, &types.BatchRequestTooLongException{}
	}
	f.batches = append(f.batches, in)
	out := &sns.PublishBatchOutput{}
	for _, e := range in.PublishBatchRequestEntries {
		switch *e.Message {
		case "bad":
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{Id: e.Id, Code: aws.String("InvalidParameter"), SenderFault: true})
		case "retry":
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{Id: e.Id, Code: aws.String("InternalError")})
		}
	}
	return out, nil
}

const arn = "arn:aws:sns:us-east-1:123456789012:orders"

func TestPublish(t *testing.T) {
	f := &fake{}
	p := xsns.New(f, xsns.Config{TopicARN: arn})
	e := xoutbox.NewEvent("orders", "order.created", []byte("hi")).WithKey("k")
	if err := p.Publish(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	in := f.single[0]
	if *in.TopicArn != arn || *in.Message != "hi" || *in.MessageAttributes[xoutbox.HeaderID].StringValue != e.ID || in.MessageGroupId != nil {
		t.Fatalf("input %+v", in)
	}
	if err := p.Publish(context.Background(), xoutbox.NewEvent("", "", []byte("bad"))); !xoutbox.IsPermanent(err) {
		t.Fatalf("InvalidParameter must be permanent: %v", err)
	}
}

func TestFIFOAttributes(t *testing.T) {
	f := &fake{}
	p := xsns.New(f, xsns.Config{TopicARNFor: func(xoutbox.Event) (string, error) { return arn + ".fifo", nil }})
	keyed, unkeyed := xoutbox.NewEvent("", "", []byte("a")).WithKey("cust"), xoutbox.NewEvent("", "", []byte("b"))
	_ = p.Publish(context.Background(), keyed)
	_ = p.Publish(context.Background(), unkeyed)
	if *f.single[0].MessageGroupId != "cust" || *f.single[0].MessageDeduplicationId != keyed.ID || *f.single[1].MessageGroupId != unkeyed.ID {
		t.Fatalf("fifo ids %+v %+v", f.single[0], f.single[1])
	}
}

func TestPublishBatch(t *testing.T) {
	f := &fake{}
	p := xsns.New(f, xsns.Config{TopicARN: arn})
	events := make([]xoutbox.Event, 25)
	for i := range events {
		events[i] = xoutbox.NewEvent("", "", []byte(strconv.Itoa(i)))
	}
	events[3].Payload, events[17].Payload = []byte("bad"), []byte("retry")
	errs := p.PublishBatch(context.Background(), events)
	if len(f.batches) != 3 {
		t.Fatalf("batches %d", len(f.batches))
	}
	for i, err := range errs {
		switch i {
		case 3:
			if !xoutbox.IsPermanent(err) {
				t.Fatalf("sender fault must be permanent: %v", err)
			}
		case 17:
			var ee *xsns.EntryError
			if err == nil || xoutbox.IsPermanent(err) || !errors.As(err, &ee) || ee.Code != "InternalError" {
				t.Fatalf("server fault must be retryable: %v", err)
			}
		default:
			if err != nil {
				t.Fatalf("event %d: %v", i, err)
			}
		}
	}
}

func TestBatchTooLongFallsBackToSingle(t *testing.T) {
	f := &fake{tooLong: true}
	p := xsns.New(f, xsns.Config{TopicARN: arn})
	errs := p.PublishBatch(context.Background(), []xoutbox.Event{xoutbox.NewEvent("", "", []byte("a")), xoutbox.NewEvent("", "", []byte("b"))})
	if errs[0] != nil || errs[1] != nil || len(f.single) != 2 {
		t.Fatalf("errs=%v singles=%d", errs, len(f.single))
	}
}

func TestNoTopic(t *testing.T) {
	p := xsns.New(&fake{}, xsns.Config{})
	if err := p.Publish(context.Background(), xoutbox.NewEvent("", "", nil)); !errors.Is(err, xsns.ErrNoTopicARN) {
		t.Fatalf("err = %v", err)
	}
}
