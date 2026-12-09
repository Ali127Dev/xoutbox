// Package sns publishes outbox events to Amazon SNS topics (standard and FIFO)
// with aws-sdk-go-v2.
//
// Every event goes to Config.TopicARN, or to the ARN Config.TopicARNFor returns
// for it. Payload is the message and MessageHeaders become string message
// attributes. For FIFO topics (ARN ending in ".fifo"), Event.Key is the message
// group ID (the event ID for unkeyed events) and the event ID is the
// deduplication ID.
//
// SNS limits are handled like in package sqs: payloads that are empty or not
// valid text are sent base64-encoded (attribute "outbox-encoding"), and headers
// that do not fit the 10-attribute limit travel as one JSON attribute
// ("outbox-headers"). Batches use PublishBatch (10 per call).
package sns

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/awsmsg"
	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

// API is the subset of *sns.Client the publisher uses.
type API interface {
	Publish(ctx context.Context, in *awssns.PublishInput, opts ...func(*awssns.Options)) (*awssns.PublishOutput, error)
	PublishBatch(ctx context.Context, in *awssns.PublishBatchInput, opts ...func(*awssns.Options)) (*awssns.PublishBatchOutput, error)
}

// Config configures the publisher. Set TopicARN, TopicARNFor, or both
// (TopicARNFor wins; return "" from it to fall back to TopicARN).
type Config struct {
	TopicARN    string
	TopicARNFor func(e xoutbox.Event) (string, error)
}

// Publisher implements xoutbox.BatchPublisher. Safe for concurrent use.
type Publisher struct {
	api API
	cfg Config
}

var _ xoutbox.BatchPublisher = (*Publisher)(nil)

// ErrNoTopicARN is returned for an event with no destination topic.
var ErrNoTopicARN = xoutbox.Permanent(errors.New("sns: no topic ARN for event"))

// New creates a publisher. client is usually *sns.Client.
func New(client API, cfg Config) *Publisher {
	if client == nil {
		panic("xoutbox/sns: nil client")
	}
	return &Publisher{api: client, cfg: cfg}
}

func (p *Publisher) topic(e xoutbox.Event) (string, error) {
	if p.cfg.TopicARNFor != nil {
		arn, err := p.cfg.TopicARNFor(e)
		if err != nil || arn != "" {
			return arn, err
		}
	}
	if p.cfg.TopicARN == "" {
		return "", ErrNoTopicARN
	}
	return p.cfg.TopicARN, nil
}

type message struct {
	body, groupID, dedupID *string
	attrs                  map[string]types.MessageAttributeValue
}

func build(arn string, e xoutbox.Event) (message, error) {
	body, enc := awsmsg.Body(e.Payload)
	h, err := awsmsg.Attributes(e, enc)
	if err != nil {
		return message{}, xoutbox.Permanent(err)
	}
	m := message{body: aws.String(body), attrs: make(map[string]types.MessageAttributeValue, len(h))}
	for k, v := range h {
		m.attrs[k] = types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
	}
	if strings.HasSuffix(arn, ".fifo") {
		group := e.Key
		if group == "" {
			group = e.ID
		}
		m.groupID, m.dedupID = aws.String(group), aws.String(e.ID)
	}
	return m, nil
}

// Publish publishes one message.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	arn, err := p.topic(e)
	if err != nil {
		return err
	}
	m, err := build(arn, e)
	if err != nil {
		return err
	}
	_, err = p.api.Publish(ctx, &awssns.PublishInput{
		TopicArn: aws.String(arn), Message: m.body, MessageAttributes: m.attrs,
		MessageGroupId: m.groupID, MessageDeduplicationId: m.dedupID,
	})
	return awsmsg.Classify(err)
}

// PublishBatch groups events by topic and sends them with PublishBatch, ten per
// call, mapping each entry's result back to its event.
func (p *Publisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	errs := make([]error, len(events))
	byTopic := map[string][]int{}
	var order []string
	for i, e := range events {
		arn, err := p.topic(e)
		if err != nil {
			errs[i] = err
			continue
		}
		if _, ok := byTopic[arn]; !ok {
			order = append(order, arn)
		}
		byTopic[arn] = append(byTopic[arn], i)
	}
	for _, arn := range order {
		idx := byTopic[arn]
		for start := 0; start < len(idx); start += 10 {
			p.sendChunk(ctx, arn, events, idx[start:min(start+10, len(idx))], errs)
		}
	}
	return errs
}

func (p *Publisher) sendChunk(ctx context.Context, arn string, events []xoutbox.Event, idx []int, errs []error) {
	entries := make([]types.PublishBatchRequestEntry, 0, len(idx))
	entryIdx := make(map[string]int, len(idx))
	for n, i := range idx {
		m, err := build(arn, events[i])
		if err != nil {
			errs[i] = err
			continue
		}
		id := strconv.Itoa(n)
		entryIdx[id] = i
		entries = append(entries, types.PublishBatchRequestEntry{
			Id: aws.String(id), Message: m.body, MessageAttributes: m.attrs,
			MessageGroupId: m.groupID, MessageDeduplicationId: m.dedupID,
		})
	}
	if len(entries) == 0 {
		return
	}
	out, err := p.api.PublishBatch(ctx, &awssns.PublishBatchInput{TopicArn: aws.String(arn), PublishBatchRequestEntries: entries})
	if err != nil {
		var tooLong *types.BatchRequestTooLongException
		if errors.As(err, &tooLong) { // the batch exceeds the request size; send one by one
			for _, i := range entryIdx {
				errs[i] = p.Publish(ctx, events[i])
			}
			return
		}
		err = awsmsg.Classify(err)
		for _, i := range entryIdx {
			errs[i] = err
		}
		return
	}
	for _, f := range out.Failed {
		i, ok := entryIdx[aws.ToString(f.Id)]
		if !ok {
			continue
		}
		ferr := &EntryError{Code: aws.ToString(f.Code), Message: aws.ToString(f.Message), SenderFault: f.SenderFault}
		if f.SenderFault || awsmsg.IsPermanentCode(ferr.Code) {
			errs[i] = xoutbox.Permanent(ferr)
		} else {
			errs[i] = ferr
		}
	}
}

// EntryError is a per-message failure reported inside a successful batch call.
type EntryError struct {
	Code        string
	Message     string
	SenderFault bool
}

func (e *EntryError) Error() string { return "sns: " + e.Code + ": " + e.Message }
