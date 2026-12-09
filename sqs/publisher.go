// Package sqs publishes outbox events to Amazon SQS (standard and FIFO queues)
// with aws-sdk-go-v2.
//
// Every event goes to Config.QueueURL, or to the URL Config.QueueURLFor returns
// for it. Payload is the message body and MessageHeaders become string message
// attributes. For FIFO queues (URL ending in ".fifo"), Event.Key is the message
// group ID (the event ID for unkeyed events, which need no ordering) and the
// event ID is the deduplication ID — SQS drops redeliveries of the same event
// inside its 5-minute deduplication window.
//
// SQS limits are handled instead of dead-lettering: a payload that is empty or
// not valid SQS text is sent base64-encoded (attribute "outbox-encoding"), and
// headers that exceed the 10-attribute limit or have invalid names travel as one
// JSON attribute ("outbox-headers"). Batches use SendMessageBatch (10 per call).
package sqs

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/awsmsg"
	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// API is the subset of *sqs.Client the publisher uses.
type API interface {
	SendMessage(ctx context.Context, in *awssqs.SendMessageInput, opts ...func(*awssqs.Options)) (*awssqs.SendMessageOutput, error)
	SendMessageBatch(ctx context.Context, in *awssqs.SendMessageBatchInput, opts ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error)
}

// Config configures the publisher. Set QueueURL, QueueURLFor, or both
// (QueueURLFor wins; return "" from it to fall back to QueueURL).
type Config struct {
	QueueURL    string
	QueueURLFor func(e xoutbox.Event) (string, error)
}

// Publisher implements xoutbox.BatchPublisher. Safe for concurrent use.
type Publisher struct {
	api API
	cfg Config
}

var _ xoutbox.BatchPublisher = (*Publisher)(nil)

// ErrNoQueue is returned for an event with no destination queue.
var ErrNoQueue = xoutbox.Permanent(errors.New("sqs: no queue URL for event"))

// New creates a publisher. client is usually *sqs.Client.
func New(client API, cfg Config) *Publisher {
	if client == nil {
		panic("xoutbox/sqs: nil client")
	}
	return &Publisher{api: client, cfg: cfg}
}

func (p *Publisher) queue(e xoutbox.Event) (string, error) {
	if p.cfg.QueueURLFor != nil {
		url, err := p.cfg.QueueURLFor(e)
		if err != nil || url != "" {
			return url, err
		}
	}
	if p.cfg.QueueURL == "" {
		return "", ErrNoQueue
	}
	return p.cfg.QueueURL, nil
}

type message struct {
	body, groupID, dedupID *string
	attrs                  map[string]types.MessageAttributeValue
}

func build(url string, e xoutbox.Event) (message, error) {
	body, enc := awsmsg.Body(e.Payload)
	h, err := awsmsg.Attributes(e, enc)
	if err != nil {
		return message{}, xoutbox.Permanent(err)
	}
	m := message{body: aws.String(body), attrs: make(map[string]types.MessageAttributeValue, len(h))}
	for k, v := range h {
		m.attrs[k] = types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
	}
	if strings.HasSuffix(url, ".fifo") {
		group := e.Key
		if group == "" {
			group = e.ID
		}
		m.groupID, m.dedupID = aws.String(group), aws.String(e.ID)
	}
	return m, nil
}

// Publish sends one message.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	url, err := p.queue(e)
	if err != nil {
		return err
	}
	m, err := build(url, e)
	if err != nil {
		return err
	}
	_, err = p.api.SendMessage(ctx, &awssqs.SendMessageInput{
		QueueUrl: aws.String(url), MessageBody: m.body, MessageAttributes: m.attrs,
		MessageGroupId: m.groupID, MessageDeduplicationId: m.dedupID,
	})
	return awsmsg.Classify(err)
}

// PublishBatch groups events by queue and sends them with SendMessageBatch, ten
// per call, mapping each entry's result back to its event.
func (p *Publisher) PublishBatch(ctx context.Context, events []xoutbox.Event) []error {
	errs := make([]error, len(events))
	byQueue := map[string][]int{}
	var order []string
	for i, e := range events {
		url, err := p.queue(e)
		if err != nil {
			errs[i] = err
			continue
		}
		if _, ok := byQueue[url]; !ok {
			order = append(order, url)
		}
		byQueue[url] = append(byQueue[url], i)
	}
	for _, url := range order {
		idx := byQueue[url]
		for start := 0; start < len(idx); start += 10 {
			p.sendChunk(ctx, url, events, idx[start:min(start+10, len(idx))], errs)
		}
	}
	return errs
}

func (p *Publisher) sendChunk(ctx context.Context, url string, events []xoutbox.Event, idx []int, errs []error) {
	entries := make([]types.SendMessageBatchRequestEntry, 0, len(idx))
	entryIdx := make(map[string]int, len(idx))
	for n, i := range idx {
		m, err := build(url, events[i])
		if err != nil {
			errs[i] = err
			continue
		}
		id := strconv.Itoa(n)
		entryIdx[id] = i
		entries = append(entries, types.SendMessageBatchRequestEntry{
			Id: aws.String(id), MessageBody: m.body, MessageAttributes: m.attrs,
			MessageGroupId: m.groupID, MessageDeduplicationId: m.dedupID,
		})
	}
	if len(entries) == 0 {
		return
	}
	out, err := p.api.SendMessageBatch(ctx, &awssqs.SendMessageBatchInput{QueueUrl: aws.String(url), Entries: entries})
	if err != nil {
		var tooLong *types.BatchRequestTooLong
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

func (e *EntryError) Error() string { return "sqs: " + e.Code + ": " + e.Message }
