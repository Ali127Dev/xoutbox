package xoutbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Worker relays events from a Store to a Publisher with at-least-once semantics.
// Run any number of workers across any number of processes; leases prevent
// double delivery under normal operation and recover events from crashed workers.
type Worker struct {
	store Store
	pub   Publisher
	batch BatchPublisher
	o     options
	wake  chan struct{}

	mu     sync.Mutex
	health Health
}

// Health is a point-in-time view of a worker's health, for readiness/liveness
// probes and dashboards.
type Health struct {
	Running             bool      // Run is executing
	LastPoll            time.Time // last time a poll finished, successfully or not
	LastSuccess         time.Time // last time a poll finished without error
	ConsecutiveFailures int       // polls in a row that returned an error
	LastError           string    // error of the last failed poll, if any
}

// Healthy reports whether the worker is running and has completed a successful
// poll within maxAge. Use a maxAge comfortably above the poll interval plus the
// store timeout.
func (h Health) Healthy(maxAge time.Duration) bool {
	return h.Running && !h.LastSuccess.IsZero() && time.Since(h.LastSuccess) <= maxAge
}

// NewWorker creates a worker. If pub implements BatchPublisher, batches are
// published in one call. NewWorker panics if store or pub is nil.
func NewWorker(store Store, pub Publisher, opts ...Option) *Worker {
	if store == nil || pub == nil {
		panic("xoutbox: NewWorker: store and publisher must not be nil")
	}
	w := &Worker{store: store, pub: pub, o: newOptions(opts), wake: make(chan struct{}, 1)}
	if bp, ok := pub.(BatchPublisher); ok {
		w.batch = bp
	}
	return w
}

// ID returns the lease owner name of this worker.
func (w *Worker) ID() string { return w.o.owner }

// Health returns the worker's current health snapshot, e.g. for a readiness
// probe: w.Health().Healthy(time.Minute).
func (w *Worker) Health() Health {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.health
}

// Notify wakes the worker immediately, e.g. right after committing a transaction
// that inserted events. It never blocks and is safe to call from any goroutine.
func (w *Worker) Notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run polls until ctx is cancelled. The in-flight batch is always finished and
// committed before Run returns, so shutdown never loses state. Returns nil on
// graceful shutdown.
func (w *Worker) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	if c, ok := w.store.(Cleaner); ok && w.o.cleanupInterval > 0 {
		wg.Go(func() { w.cleanupLoop(ctx, c) })
	}

	w.setRunning(true)
	defer w.setRunning(false)

	// The batch in flight when ctx is cancelled must still be committed, so
	// polls run on a context that ignores cancellation; every store and
	// publisher call inside is bounded by its own timeout instead.
	work := context.WithoutCancel(ctx)
	timer := time.NewTimer(0)
	defer timer.Stop()
	streak := 0
	w.o.logger.Info("xoutbox: worker started", "worker", w.o.owner)

	for {
		select {
		case <-ctx.Done():
			w.o.logger.Info("xoutbox: worker stopped", "worker", w.o.owner)
			return nil
		case <-timer.C:
		case <-w.wake:
		}
		if ctx.Err() != nil {
			continue
		}

		res, err := w.runOnce(work)
		next := w.o.pollInterval
		switch {
		case err != nil:
			streak++
			next = min(max(w.o.pollInterval, time.Second)<<min(streak, 5), 30*time.Second)
			w.o.logger.Error("xoutbox: batch failed", "worker", w.o.owner, "err", err, "retry_in", next)
		case res.Claimed >= w.o.batchSize || res.Published > 0:
			// More work is likely: a full batch, or (with strict ordering,
			// where a claim returns one event per key) the next event of a
			// key that just made progress. Poll again right away.
			streak, next = 0, 0
		default:
			streak = 0
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(next)
	}
}

// RunOnce claims, publishes and commits a single batch. It returns the number of
// events claimed. Useful for tests, cron jobs and serverless environments.
//
// Once events are claimed, their outcome is committed even if ctx is cancelled
// meanwhile (bounded by the store timeout), so cancelling never strands leased
// events until their lease expires.
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	res, err := w.runOnce(ctx)
	return res.Claimed, err
}

func (w *Worker) runOnce(ctx context.Context) (res BatchResult, err error) {
	defer func() { w.recordPoll(err) }()

	start := time.Now()
	// Taken before Claim, so it is a conservative bound on when the lease ends.
	leaseEnd := start.Add(w.o.lease)

	claimCtx, cancel := context.WithTimeout(ctx, w.o.storeTimeout)
	events, err := w.store.Claim(claimCtx, w.o.owner, w.o.batchSize, w.o.lease)
	cancel()
	if err != nil {
		w.storeError("claim", err)
		return res, fmt.Errorf("xoutbox: claim: %w", err)
	}
	if len(events) == 0 {
		return res, nil
	}

	var out outcome
	if w.batch != nil {
		out = w.publishBatches(ctx, events, leaseEnd)
	} else {
		out = w.publishGrouped(ctx, events, leaseEnd)
	}
	res, err = w.commit(context.WithoutCancel(ctx), out)
	res.Claimed, res.Duration = len(events), time.Since(start)
	w.eachHook(func(h Hooks) {
		if h.OnBatch != nil {
			h.OnBatch(res)
		}
	})
	return res, err
}

type failed struct {
	e        Event
	err      error
	f        Failure
	released bool // handed back unattempted: no attempt consumed, not logged as a failure
}

type outcome struct {
	ok     []Event
	failed []failed
}

// publishBatches publishes through the BatchPublisher in rounds that keep the
// per-key guarantees of publishGrouped: a round holds at most one event per
// key (plus any number of unkeyed events), the next event of a key is only
// sent in a later round after its predecessor succeeded, and events behind a
// failure — or left when the lease budget runs out — are released without
// consuming an attempt. Without same-key events (always the case with strict
// store ordering), this is a single PublishBatch call.
func (w *Worker) publishBatches(ctx context.Context, events []Event, leaseEnd time.Time) outcome {
	var (
		out    outcome
		groups = groupByKey(events)
		budget = w.o.publishTimeout + w.o.lease/10
	)
	for pos := 0; len(groups) > 0; pos++ {
		if pos > 0 && time.Until(leaseEnd) < budget {
			for _, g := range groups {
				out.failed = append(out.failed, released(g[pos:], 0, "lease budget exhausted")...)
			}
			break
		}
		round := make([]Event, len(groups))
		for i, g := range groups {
			round[i] = g[pos]
		}
		res := w.publishBatch(ctx, round)
		out.ok = append(out.ok, res.ok...)

		failedAt := make(map[string]failed, len(res.failed))
		for _, f := range res.failed {
			failedAt[f.e.ID] = f
		}
		next := groups[:0]
		for _, g := range groups {
			f, isFailed := failedAt[g[pos].ID]
			if isFailed {
				out.failed = append(out.failed, f)
				delay := f.f.Delay
				if f.f.Dead {
					delay = 0
				}
				out.failed = append(out.failed, released(g[pos+1:], delay, "blocked by failed event "+f.e.ID)...)
				continue
			}
			if pos+1 < len(g) {
				next = append(next, g)
			}
		}
		groups = next
	}
	return out
}

func (w *Worker) publishBatch(ctx context.Context, events []Event) outcome {
	ctx, cancel := context.WithTimeout(ctx, w.o.publishTimeout)
	defer cancel()

	var panicErr error
	errs := func() (errs []error) {
		defer func() {
			if r := recover(); r != nil {
				errs = nil
				panicErr = fmt.Errorf("xoutbox: publisher panic: %v", r)
			}
		}()
		return w.batch.PublishBatch(ctx, events)
	}()
	if panicErr != nil || len(errs) != len(events) {
		err := panicErr
		if err == nil {
			err = fmt.Errorf("xoutbox: PublishBatch returned %d results for %d events", len(errs), len(events))
		}
		errs = make([]error, len(events))
		for i := range errs {
			errs[i] = err
		}
	}

	var out outcome
	for i, e := range events {
		if errs[i] == nil {
			out.ok = append(out.ok, e)
		} else {
			out.failed = append(out.failed, failed{e: e, err: errs[i], f: w.failure(e, errs[i])})
		}
	}
	return out
}

// publishGrouped publishes events sharing a Key sequentially (preserving order)
// and different keys in parallel. When an event fails, the rest of its group is
// released without consuming an attempt. Events that could not be published and
// committed before leaseEnd are released the same way, so a slow broker never
// lets another worker re-claim (and double-publish) events still in flight.
func (w *Worker) publishGrouped(ctx context.Context, events []Event, leaseEnd time.Time) outcome {
	var (
		out outcome
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, w.o.concurrency)
		// Room needed to finish one more publish and still commit inside the lease.
		budget = w.o.publishTimeout + w.o.lease/10
	)
	for _, g := range groupByKey(events) {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			for i, e := range g {
				if time.Until(leaseEnd) < budget {
					mu.Lock()
					out.failed = append(out.failed, released(g[i:], 0, "lease budget exhausted")...)
					mu.Unlock()
					return
				}
				err := w.publish(ctx, e)
				mu.Lock()
				if err == nil {
					out.ok = append(out.ok, e)
					mu.Unlock()
					continue
				}
				f := w.failure(e, err)
				out.failed = append(out.failed, failed{e: e, err: err, f: f})
				delay := f.Delay
				if f.Dead {
					delay = 0
				}
				out.failed = append(out.failed, released(g[i+1:], delay, "blocked by failed event "+e.ID)...)
				mu.Unlock()
				return
			}
		})
	}
	wg.Wait()
	return out
}

// released puts claimed-but-unattempted events back without consuming an attempt.
func released(events []Event, delay time.Duration, reason string) []failed {
	out := make([]failed, 0, len(events))
	for _, r := range events {
		out = append(out, failed{e: r, err: errors.New(reason), released: true, f: Failure{
			ID: r.ID, Attempts: r.Attempts - 1, Delay: delay, Error: reason,
		}})
	}
	return out
}

func (w *Worker) publish(ctx context.Context, e Event) (err error) {
	ctx, cancel := context.WithTimeout(ctx, w.o.publishTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("xoutbox: publisher panic: %v", r)
		}
	}()
	return w.pub.Publish(ctx, e)
}

func (w *Worker) failure(e Event, err error) Failure {
	dead := IsPermanent(err) || (e.MaxAttempts > 0 && e.Attempts >= e.MaxAttempts)
	return Failure{ID: e.ID, Attempts: e.Attempts, Delay: w.o.backoff(e.Attempts), Error: err.Error(), Dead: dead}
}

// storeCall runs fn with the store timeout and a few quick retries.
func (w *Worker) storeCall(ctx context.Context, fn func(ctx context.Context) error) error {
	var err error
	for i := range 3 {
		callCtx, cancel := context.WithTimeout(ctx, w.o.storeTimeout)
		err = fn(callCtx)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(i+1) * 100 * time.Millisecond):
		}
	}
	return err
}

func (w *Worker) commit(ctx context.Context, out outcome) (BatchResult, error) {
	var (
		res  BatchResult
		errs []error
	)
	if len(out.ok) > 0 {
		ids := make([]string, len(out.ok))
		for i, e := range out.ok {
			ids[i] = e.ID
		}
		if err := w.storeCall(ctx, func(ctx context.Context) error { return w.store.MarkPublished(ctx, ids) }); err != nil {
			w.storeError("mark_published", err)
			errs = append(errs, fmt.Errorf("xoutbox: mark published: %w", err))
		} else {
			res.Published = len(out.ok)
			w.eachHook(func(h Hooks) {
				if h.OnPublished != nil {
					for _, e := range out.ok {
						h.OnPublished(e)
					}
				}
			})
		}
	}
	for _, f := range out.failed {
		if err := w.storeCall(ctx, func(ctx context.Context) error { return w.store.MarkFailed(ctx, w.o.owner, f.f) }); err != nil {
			w.storeError("mark_failed", err)
			errs = append(errs, fmt.Errorf("xoutbox: mark failed %s: %w", f.e.ID, err))
			continue
		}
		if f.released {
			res.Released++
			continue
		}
		res.Failed++
		lvl := slog.LevelWarn
		if f.f.Dead {
			res.Dead++
			lvl = slog.LevelError
		}
		w.o.logger.Log(ctx, lvl, "xoutbox: publish failed", "worker", w.o.owner, "event_id", f.e.ID,
			"topic", f.e.Topic, "type", f.e.Type, "attempt", f.e.Attempts, "dead", f.f.Dead, "retry_in", f.f.Delay, "err", f.err)
		w.eachHook(func(h Hooks) {
			if h.OnFailed != nil {
				h.OnFailed(f.e, f.err, f.f.Dead)
			}
		})
	}
	return res, errors.Join(errs...)
}

func (w *Worker) cleanupLoop(ctx context.Context, c Cleaner) {
	t := time.NewTicker(w.o.cleanupInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cctx, cancel := context.WithTimeout(ctx, w.o.storeTimeout)
			n, err := c.Cleanup(cctx, w.o.retention)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					w.storeError("cleanup", err)
					w.o.logger.Error("xoutbox: cleanup failed", "worker", w.o.owner, "err", err)
				}
			} else if n > 0 {
				w.o.logger.Info("xoutbox: cleanup", "worker", w.o.owner, "deleted", n)
			}
		}
	}
}

func (w *Worker) storeError(op string, err error) {
	w.eachHook(func(h Hooks) {
		if h.OnStoreError != nil {
			h.OnStoreError(op, err)
		}
	})
}

// eachHook calls fn for every installed Hooks value, containing panics so a
// faulty metrics callback can never crash the worker or skip a commit.
func (w *Worker) eachHook(fn func(Hooks)) {
	for _, h := range w.o.hooks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					w.o.logger.Error("xoutbox: hook panic", "worker", w.o.owner, "panic", r)
				}
			}()
			fn(h)
		}()
	}
}

func (w *Worker) setRunning(running bool) {
	w.mu.Lock()
	w.health.Running = running
	w.mu.Unlock()
}

func (w *Worker) recordPoll(err error) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.health.LastPoll = now
	if err != nil {
		w.health.ConsecutiveFailures++
		w.health.LastError = err.Error()
		return
	}
	w.health.LastSuccess = now
	w.health.ConsecutiveFailures = 0
	w.health.LastError = ""
}

func groupByKey(events []Event) [][]Event {
	groups := make([][]Event, 0, len(events))
	idx := make(map[string]int)
	for _, e := range events {
		if e.Key != "" {
			if i, ok := idx[e.Key]; ok {
				groups[i] = append(groups[i], e)
				continue
			}
			idx[e.Key] = len(groups)
		}
		groups = append(groups, []Event{e})
	}
	return groups
}
