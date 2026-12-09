package xoutbox

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
)

// Publisher delivers a single event to a broker. Publish must return only after
// the broker has durably accepted the message, and must honor ctx: the worker
// bounds every call with its publish timeout.
//
// Return an error wrapped with Permanent for failures that retrying cannot fix
// (an invalid or oversized message); every other error is retried with backoff.
type Publisher interface {
	Publish(ctx context.Context, e Event) error
}

// BatchPublisher is an optional fast path. PublishBatch must return exactly one
// entry per event, in order (nil on success). The worker uses it automatically.
type BatchPublisher interface {
	Publisher
	PublishBatch(ctx context.Context, events []Event) []error
}

// PublisherFunc adapts a function to the Publisher interface.
type PublisherFunc func(ctx context.Context, e Event) error

// Publish calls f(ctx, e).
func (f PublisherFunc) Publish(ctx context.Context, e Event) error { return f(ctx, e) }

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marks err as non-retryable: the event goes straight to the
// dead-letter state. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err (or any error it wraps) was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// ErrNoTopic is returned when neither the event nor the publisher defines a destination.
var ErrNoTopic = Permanent(errors.New("xoutbox: event has no topic"))

// ErrNoRoute is returned by a router when no route matches an event.
var ErrNoRoute = Permanent(errors.New("xoutbox: no route matches event"))

// ResolveTopic returns e.Topic, falling back to def.
func ResolveTopic(e Event, def string) (string, error) {
	if e.Topic != "" {
		return e.Topic, nil
	}
	if def != "" {
		return def, nil
	}
	return "", ErrNoTopic
}

// MessageHeaders returns the headers a publisher should attach to the broker
// message: the event's own headers plus the HeaderID, HeaderType and HeaderKey
// metadata. Metadata always wins over an event header with the same name.
func MessageHeaders(e Event) map[string]string {
	h := make(map[string]string, len(e.Headers)+3)
	maps.Copy(h, e.Headers)
	h[HeaderID] = e.ID
	if e.Type != "" {
		h[HeaderType] = e.Type
	}
	if e.Key != "" {
		h[HeaderKey] = e.Key
	}
	return h
}

// Route sends the events it matches to Publisher. Build one with TopicRoute,
// PrefixRoute or DefaultRoute, or set Match yourself.
type Route struct {
	Match     func(e Event) bool
	Publisher Publisher
}

// TopicRoute matches events whose Topic equals topic.
func TopicRoute(topic string, p Publisher) Route {
	return Route{Match: func(e Event) bool { return e.Topic == topic }, Publisher: p}
}

// PrefixRoute matches events whose Topic starts with prefix.
func PrefixRoute(prefix string, p Publisher) Route {
	return Route{Match: func(e Event) bool { return strings.HasPrefix(e.Topic, prefix) }, Publisher: p}
}

// DefaultRoute matches every event; put it last.
func DefaultRoute(p Publisher) Route {
	return Route{Match: func(Event) bool { return true }, Publisher: p}
}

// NewRouter returns a Publisher that sends each event to the first route whose
// Match returns true, so one worker can feed several brokers (e.g. "billing.*"
// to Kafka, everything else to NATS). An event no route matches fails with
// ErrNoRoute, which is permanent.
//
// If every route's publisher is a BatchPublisher, the router is one too: a batch
// is split per route, sub-batches run in parallel and results are reassembled in
// order. Otherwise the router is a plain Publisher, so the worker keeps its
// per-key ordering and concurrency for single-event publishing.
//
// NewRouter panics if a route has a nil Match or Publisher.
func NewRouter(routes ...Route) Publisher {
	allBatch := true
	for i, r := range routes {
		if r.Match == nil || r.Publisher == nil {
			panic("xoutbox: NewRouter: route " + strconv.Itoa(i) + " has a nil Match or Publisher")
		}
		if _, ok := r.Publisher.(BatchPublisher); !ok {
			allBatch = false
		}
	}
	rt := &router{routes: routes}
	if !allBatch {
		return rt
	}
	br := &batchRouter{router: rt, batch: make([]BatchPublisher, len(routes))}
	for i, r := range routes {
		br.batch[i] = r.Publisher.(BatchPublisher) //nolint:errcheck // checked above
	}
	return br
}

type router struct{ routes []Route }

func (r *router) target(e Event) (int, bool) {
	for i, rt := range r.routes {
		if rt.Match(e) {
			return i, true
		}
	}
	return -1, false
}

func (r *router) Publish(ctx context.Context, e Event) error {
	i, ok := r.target(e)
	if !ok {
		return ErrNoRoute
	}
	return r.routes[i].Publisher.Publish(ctx, e)
}

type batchRouter struct {
	*router
	batch []BatchPublisher // routes[i].Publisher as a BatchPublisher
}

func (r *batchRouter) PublishBatch(ctx context.Context, events []Event) []error {
	errs := make([]error, len(events))
	groups := make(map[int][]int)
	for i, e := range events {
		t, ok := r.target(e)
		if !ok {
			errs[i] = ErrNoRoute
			continue
		}
		groups[t] = append(groups[t], i)
	}

	var wg sync.WaitGroup
	for t, idx := range groups {
		wg.Go(func() {
			// A panic in a goroutine cannot be recovered by the caller, so
			// contain it here and fail just this route's events.
			defer func() {
				if v := recover(); v != nil {
					err := fmt.Errorf("xoutbox: routed publisher panic: %v", v)
					for _, i := range idx {
						errs[i] = err
					}
				}
			}()
			sub := make([]Event, len(idx))
			for j, i := range idx {
				sub[j] = events[i]
			}
			res := r.batch[t].PublishBatch(ctx, sub)
			for j, i := range idx {
				if j < len(res) {
					errs[i] = res[j]
				} else {
					errs[i] = errors.New("xoutbox: routed PublishBatch returned too few results")
				}
			}
		})
	}
	wg.Wait()
	return errs
}
