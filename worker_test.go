package xoutbox_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/memstore"
)

var noDelay = xoutbox.WithBackoff(xoutbox.ConstantBackoff(0))

func newStore(t *testing.T, events ...xoutbox.Event) *memstore.Store {
	t.Helper()
	s := memstore.New()
	if err := s.Insert(context.Background(), events...); err != nil {
		t.Fatal(err)
	}
	return s
}

func count(s *memstore.Store, st xoutbox.Status) int { return len(s.Records(st)) }

func events(n int, key string) []xoutbox.Event {
	out := make([]xoutbox.Event, n)
	for i := range out {
		out[i] = xoutbox.NewEvent("t", "x", []byte("p")).WithKey(key)
	}
	return out
}

func drain(t *testing.T, w *xoutbox.Worker) {
	t.Helper()
	for range 100 {
		n, err := w.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
	t.Fatal("worker did not drain")
}

func TestPublishesAll(t *testing.T) {
	s := newStore(t, events(25, "")...)
	var got atomic.Int64
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { got.Add(1); return nil })
	drain(t, xoutbox.NewWorker(s, pub, xoutbox.WithBatchSize(10)))
	if got.Load() != 25 || count(s, xoutbox.StatusPublished) != 25 {
		t.Fatalf("published %d, rows %d", got.Load(), count(s, xoutbox.StatusPublished))
	}
}

func TestRetryThenDead(t *testing.T) {
	s := newStore(t, xoutbox.NewEvent("t", "x", nil).WithMaxAttempts(3))
	calls, deadHooks := 0, 0
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { calls++; return errors.New("boom") })
	hooks := xoutbox.WithHooks(xoutbox.Hooks{OnFailed: func(_ xoutbox.Event, _ error, dead bool) {
		if dead {
			deadHooks++
		}
	}})
	drain(t, xoutbox.NewWorker(s, pub, noDelay, hooks))
	dead := s.Records(xoutbox.StatusDead)
	if calls != 3 || deadHooks != 1 || len(dead) != 1 || dead[0].LastError != "boom" {
		t.Fatalf("calls=%d deadHooks=%d dead=%+v", calls, deadHooks, dead)
	}
}

func TestPermanentGoesDead(t *testing.T) {
	s := newStore(t, xoutbox.NewEvent("t", "x", nil))
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { return xoutbox.Permanent(errors.New("bad")) })
	drain(t, xoutbox.NewWorker(s, pub, noDelay))
	if count(s, xoutbox.StatusDead) != 1 {
		t.Fatal("expected dead")
	}
}

func TestKeyOrderingPreservedOnFailure(t *testing.T) {
	evs := make([]xoutbox.Event, 0, 3)
	for _, id := range []string{"a1", "a2", "a3"} {
		e := xoutbox.NewEvent("t", "x", nil).WithKey("a")
		e.ID = id
		evs = append(evs, e)
	}
	s := newStore(t, evs...)
	var order []string
	failed := false
	pub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
		if e.ID == "a1" && !failed {
			failed = true
			return errors.New("transient")
		}
		order = append(order, e.ID)
		return nil
	})
	drain(t, xoutbox.NewWorker(s, pub, noDelay))
	if !slices.Equal(order, []string{"a1", "a2", "a3"}) {
		t.Fatalf("order %v", order)
	}
	for _, r := range s.Records() {
		if r.Event.ID != "a1" && r.Event.Attempts != 1 {
			t.Fatalf("blocked event %s consumed an attempt: %d", r.Event.ID, r.Event.Attempts)
		}
	}
}

type batchPub struct{ calls int }

func (b *batchPub) Publish(context.Context, xoutbox.Event) error { return errors.New("unused") }
func (b *batchPub) PublishBatch(_ context.Context, ev []xoutbox.Event) []error {
	b.calls++
	errs := make([]error, len(ev))
	errs[0] = xoutbox.Permanent(errors.New("first is bad"))
	return errs
}

func TestBatchPublisher(t *testing.T) {
	s := newStore(t, events(5, "")...)
	b := &batchPub{}
	var res xoutbox.BatchResult
	w := xoutbox.NewWorker(s, b, xoutbox.WithHooks(xoutbox.Hooks{OnBatch: func(r xoutbox.BatchResult) { res = r }}))
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.calls != 1 || count(s, xoutbox.StatusPublished) != 4 || count(s, xoutbox.StatusDead) != 1 {
		t.Fatalf("calls=%d published=%d", b.calls, count(s, xoutbox.StatusPublished))
	}
	if res.Claimed != 5 || res.Published != 4 || res.Failed != 1 || res.Dead != 1 || res.Duration <= 0 {
		t.Fatalf("batch result %+v", res)
	}
}

type shortBatchPub struct{}

func (shortBatchPub) Publish(context.Context, xoutbox.Event) error { return nil }
func (shortBatchPub) PublishBatch(context.Context, []xoutbox.Event) []error {
	return []error{nil}
}

func TestBatchPublisherWrongResultCountFailsAll(t *testing.T) {
	s := newStore(t, events(3, "")...)
	if _, err := xoutbox.NewWorker(s, shortBatchPub{}, noDelay).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count(s, xoutbox.StatusPending) != 3 {
		t.Fatal("a malformed batch result must not mark anything published")
	}
}

type panicBatchPub struct{}

func (panicBatchPub) Publish(context.Context, xoutbox.Event) error { return nil }
func (panicBatchPub) PublishBatch(context.Context, []xoutbox.Event) []error {
	panic("batch boom")
}

func TestPanicRecovered(t *testing.T) {
	s := newStore(t, xoutbox.NewEvent("t", "x", nil))
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { panic("oops") })
	if _, err := xoutbox.NewWorker(s, pub, noDelay).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count(s, xoutbox.StatusPending) != 1 {
		t.Fatal("panicking event should be retried")
	}

	s = newStore(t, xoutbox.NewEvent("t", "x", nil))
	if _, err := xoutbox.NewWorker(s, panicBatchPub{}, noDelay).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := s.Records(xoutbox.StatusPending)
	if len(r) != 1 || !strings.Contains(r[0].LastError, "batch boom") {
		t.Fatalf("batch panic should be retried with its message recorded: %+v", r)
	}
}

func TestHooksPanicAndAreAdditive(t *testing.T) {
	s := newStore(t, events(2, "")...)
	var a, b atomic.Int64
	w := xoutbox.NewWorker(s, xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { return nil }),
		xoutbox.WithHooks(xoutbox.Hooks{OnPublished: func(xoutbox.Event) { a.Add(1); panic("hook bug") }}),
		xoutbox.WithHooks(xoutbox.Hooks{OnPublished: func(xoutbox.Event) { b.Add(1) }}),
	)
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if a.Load() != 1 || b.Load() != 2 || count(s, xoutbox.StatusPublished) != 2 {
		t.Fatalf("a=%d b=%d published=%d", a.Load(), b.Load(), count(s, xoutbox.StatusPublished))
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	s := newStore(t, xoutbox.NewEvent("t", "x", nil))
	ctx, cancel := context.WithCancel(context.Background())
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { cancel(); return nil })
	w := xoutbox.NewWorker(s, pub)
	done := make(chan error)
	go func() { done <- w.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil || count(s, xoutbox.StatusPublished) != 1 {
			t.Fatalf("err=%v published=%d", err, count(s, xoutbox.StatusPublished))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	if w.Health().Running {
		t.Fatal("Health().Running after Run returned")
	}
}

func TestRunOnceCommitsEvenIfCancelled(t *testing.T) {
	s := newStore(t, xoutbox.NewEvent("t", "x", nil))
	ctx, cancel := context.WithCancel(context.Background())
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { cancel(); return nil })
	if _, err := xoutbox.NewWorker(s, pub).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if count(s, xoutbox.StatusPublished) != 1 {
		t.Fatal("published event not committed after cancellation")
	}
}

func TestLeaseBudgetReleasesUnpublished(t *testing.T) {
	s := newStore(t, events(5, "k")...)
	pub := xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { time.Sleep(60 * time.Millisecond); return nil })
	var res xoutbox.BatchResult
	w := xoutbox.NewWorker(s, pub, noDelay, xoutbox.WithPublishTimeout(50*time.Millisecond), xoutbox.WithLease(100*time.Millisecond),
		xoutbox.WithHooks(xoutbox.Hooks{OnBatch: func(r xoutbox.BatchResult) { res = r }}))
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count(s, xoutbox.StatusPublished) != 1 || count(s, xoutbox.StatusPending) != 4 || res.Released != 4 {
		t.Fatalf("published=%d pending=%d result=%+v", count(s, xoutbox.StatusPublished), count(s, xoutbox.StatusPending), res)
	}
	for _, r := range s.Records(xoutbox.StatusPending) {
		if r.Event.Attempts != 0 {
			t.Fatalf("released event consumed an attempt: %d", r.Event.Attempts)
		}
	}
}

// hangingStore blocks Claim until its context is done, like a dead DB connection.
type hangingStore struct{ *memstore.Store }

func (hangingStore) Claim(ctx context.Context, _ string, _ int, _ time.Duration) ([]xoutbox.Event, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestStoreTimeoutAndHealth(t *testing.T) {
	w := xoutbox.NewWorker(hangingStore{memstore.New()}, xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { return nil }),
		xoutbox.WithStoreTimeout(50*time.Millisecond))
	start := time.Now()
	_, err := w.RunOnce(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("err=%v after %v", err, time.Since(start))
	}
	h := w.Health()
	if h.ConsecutiveFailures != 1 || h.LastError == "" || !h.LastSuccess.IsZero() || h.Healthy(time.Hour) {
		t.Fatalf("health %+v", h)
	}

	ok := xoutbox.NewWorker(memstore.New(), xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { return nil }),
		xoutbox.WithPollInterval(10*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = ok.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for !ok.Health().Healthy(time.Second) {
		if time.Now().After(deadline) {
			t.Fatalf("worker never healthy: %+v", ok.Health())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNotifyWakesWorker(t *testing.T) {
	s := memstore.New()
	got := make(chan struct{}, 1)
	w := xoutbox.NewWorker(s, xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { got <- struct{}{}; return nil }),
		xoutbox.WithPollInterval(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	time.Sleep(50 * time.Millisecond) // let the first (empty) poll happen
	if err := s.Insert(ctx, xoutbox.NewEvent("t", "x", nil)); err != nil {
		t.Fatal(err)
	}
	w.Notify()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("Notify did not wake the worker")
	}
}

func TestExponentialBackoff(t *testing.T) {
	b := xoutbox.ExponentialBackoff(time.Second, 5*time.Minute)
	for attempt := range 200 {
		d := b(attempt)
		upper := min(time.Second<<min(max(attempt-1, 0), 20), 5*time.Minute)
		if d < upper/2 || d > upper {
			t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, upper/2, upper)
		}
	}
	// Large bases used to overflow into tiny delays.
	big := xoutbox.ExponentialBackoff(5*time.Second, time.Hour)
	if d := big(60); d < 30*time.Minute {
		t.Fatalf("overflowed: %v", d)
	}
	if d := xoutbox.ExponentialBackoff(-1, -1)(3); d != 0 {
		t.Fatalf("negative args: %v", d)
	}
}

func TestNewWorkerPanicsOnNil(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	xoutbox.NewWorker(nil, nil)
}

func TestNewIDIsV7(t *testing.T) {
	a, b := xoutbox.NewID(), xoutbox.NewID()
	if len(a) != 36 || a[14] != '7' || a == b || !strings.ContainsAny(a[19:20], "89ab") {
		t.Fatalf("bad ids %s %s", a, b)
	}
}

func TestMessageHeaders(t *testing.T) {
	e := xoutbox.NewEvent("t", "order.created", nil).WithKey("k").WithHeader(xoutbox.HeaderID, "spoofed").WithHeader("x", "y")
	h := xoutbox.MessageHeaders(e)
	if h[xoutbox.HeaderID] != e.ID || h[xoutbox.HeaderType] != "order.created" || h[xoutbox.HeaderKey] != "k" || h["x"] != "y" {
		t.Fatalf("headers %v", h)
	}
}

func TestExecFunc(t *testing.T) {
	var q string
	ex := xoutbox.ExecFunc(func(_ context.Context, query string, _ ...any) (sql.Result, error) { q = query; return nil, nil })
	if _, err := ex.ExecContext(context.Background(), "SELECT 1"); err != nil || q != "SELECT 1" {
		t.Fatal("ExecFunc did not forward")
	}
}

func TestRouter(t *testing.T) {
	var mu sync.Mutex
	got := map[string][]string{}
	record := func(name string) xoutbox.PublisherFunc {
		return func(_ context.Context, e xoutbox.Event) error {
			mu.Lock()
			got[name] = append(got[name], e.Topic)
			mu.Unlock()
			return nil
		}
	}
	r := xoutbox.NewRouter(
		xoutbox.TopicRoute("audit", record("audit")),
		xoutbox.PrefixRoute("billing.", record("billing")),
	)
	if _, ok := r.(xoutbox.BatchPublisher); ok {
		t.Fatal("router over plain publishers must not be a BatchPublisher")
	}
	ctx := context.Background()
	for _, topic := range []string{"audit", "billing.paid", "billing.refunded"} {
		if err := r.Publish(ctx, xoutbox.NewEvent(topic, "x", nil)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Publish(ctx, xoutbox.NewEvent("other", "x", nil)); !errors.Is(err, xoutbox.ErrNoRoute) || !xoutbox.IsPermanent(err) {
		t.Fatalf("unrouted err = %v", err)
	}
	if len(got["audit"]) != 1 || len(got["billing"]) != 2 {
		t.Fatalf("routed %v", got)
	}
}

type recordingBatch struct {
	name string
	fail string
	mu   *sync.Mutex
	seen map[string][]string
}

func (r recordingBatch) Publish(ctx context.Context, e xoutbox.Event) error {
	return r.PublishBatch(ctx, []xoutbox.Event{e})[0]
}

func (r recordingBatch) PublishBatch(_ context.Context, evs []xoutbox.Event) []error {
	if r.name == "panic" {
		panic("route boom")
	}
	errs := make([]error, len(evs))
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, e := range evs {
		if e.Type == r.fail {
			errs[i] = errors.New("fail")
			continue
		}
		r.seen[r.name] = append(r.seen[r.name], e.ID)
	}
	return errs
}

func TestBatchRouter(t *testing.T) {
	mu, seen := &sync.Mutex{}, map[string][]string{}
	r := xoutbox.NewRouter(
		xoutbox.TopicRoute("a", recordingBatch{name: "a", fail: "bad", mu: mu, seen: seen}),
		xoutbox.TopicRoute("p", recordingBatch{name: "panic", mu: mu, seen: seen}),
		xoutbox.DefaultRoute(recordingBatch{name: "rest", mu: mu, seen: seen}),
	)
	bp, ok := r.(xoutbox.BatchPublisher)
	if !ok {
		t.Fatal("router over batch publishers must be a BatchPublisher")
	}
	evs := []xoutbox.Event{
		xoutbox.NewEvent("a", "ok", nil), xoutbox.NewEvent("z", "ok", nil),
		xoutbox.NewEvent("a", "bad", nil), xoutbox.NewEvent("p", "ok", nil), xoutbox.NewEvent("a", "ok", nil),
	}
	errs := bp.PublishBatch(context.Background(), evs)
	if len(errs) != 5 || errs[0] != nil || errs[1] != nil || errs[2] == nil || errs[3] == nil || errs[4] != nil {
		t.Fatalf("errs %v", errs)
	}
	if !slices.Equal(seen["a"], []string{evs[0].ID, evs[4].ID}) || len(seen["rest"]) != 1 {
		t.Fatalf("seen %v", seen)
	}
}

func TestNewRouterPanicsOnInvalidRoute(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	xoutbox.NewRouter(xoutbox.Route{})
}

func TestNewIDTimestamp(t *testing.T) {
	id := xoutbox.NewID()
	hexts := strings.ReplaceAll(id[:13], "-", "")
	var ms int64
	for _, c := range hexts {
		ms = ms<<4 | int64(strings.IndexRune("0123456789abcdef", c))
	}
	if d := time.Since(time.UnixMilli(ms)); d < 0 || d > time.Minute {
		t.Fatalf("UUIDv7 timestamp off by %v (%s)", d, id)
	}
}

// orderedBatchPub records broker order and fails event IDs listed in failOnce once.
type orderedBatchPub struct {
	mu       sync.Mutex
	order    []string
	calls    int
	failOnce map[string]bool
}

func (p *orderedBatchPub) Publish(context.Context, xoutbox.Event) error { return errors.New("unused") }
func (p *orderedBatchPub) PublishBatch(_ context.Context, evs []xoutbox.Event) []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	errs := make([]error, len(evs))
	for i, e := range evs {
		if p.failOnce[e.ID] {
			delete(p.failOnce, e.ID)
			errs[i] = errors.New("transient")
			continue
		}
		p.order = append(p.order, e.ID)
	}
	return errs
}

func TestBatchPublisherKeepsKeyOrderOnFailure(t *testing.T) {
	evs := []xoutbox.Event{
		xoutbox.NewEvent("t", "x", nil).WithKey("k"),
		xoutbox.NewEvent("t", "x", nil).WithKey("k"),
		xoutbox.NewEvent("t", "x", nil).WithKey("k"),
		xoutbox.NewEvent("t", "x", nil), // unkeyed, unaffected
	}
	s := newStore(t, evs...)
	p := &orderedBatchPub{failOnce: map[string]bool{evs[0].ID: true}}
	drain(t, xoutbox.NewWorker(s, p, noDelay))
	var keyed []string
	for _, id := range p.order {
		if id != evs[3].ID {
			keyed = append(keyed, id)
		}
	}
	if !slices.Equal(keyed, []string{evs[0].ID, evs[1].ID, evs[2].ID}) {
		t.Fatalf("broker order %v", p.order)
	}
	for _, r := range s.Records() {
		if r.Event.ID != evs[0].ID && r.Event.Attempts != 1 {
			t.Fatalf("held-back event %s consumed an attempt: %d", r.Event.ID, r.Event.Attempts)
		}
	}
}

func TestBatchPublisherSingleCallWithoutSharedKeys(t *testing.T) {
	s := newStore(t, append(events(3, ""), xoutbox.NewEvent("t", "x", nil).WithKey("a"), xoutbox.NewEvent("t", "x", nil).WithKey("b"))...)
	p := &orderedBatchPub{failOnce: map[string]bool{}}
	if _, err := xoutbox.NewWorker(s, p).RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.calls != 1 || len(p.order) != 5 {
		t.Fatalf("calls=%d published=%d", p.calls, len(p.order))
	}
}

func TestStrictOrderingDrainsHotKeyWithoutWaitingForPolls(t *testing.T) {
	s := memstore.New(memstore.WithOrdering())
	if err := s.Insert(context.Background(), events(50, "hot")...); err != nil {
		t.Fatal(err)
	}
	var got atomic.Int64
	w := xoutbox.NewWorker(s, xoutbox.PublisherFunc(func(context.Context, xoutbox.Event) error { got.Add(1); return nil }),
		xoutbox.WithPollInterval(time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for got.Load() < 50 {
		if time.Now().After(deadline) {
			t.Fatalf("hot key drained %d/50 events", got.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
