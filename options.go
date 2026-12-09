package xoutbox

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"time"
)

// Backoff returns the delay before the next attempt, given the attempts made so far.
type Backoff func(attempt int) time.Duration

// ExponentialBackoff doubles the delay per attempt, starting at base and capped
// at maxDelay, with equal jitter (the result is uniformly distributed in
// [d/2, d]). It never overflows, and non-positive arguments are treated as 0.
func ExponentialBackoff(base, maxDelay time.Duration) Backoff {
	base, maxDelay = max(base, 0), max(maxDelay, 0)
	return func(attempt int) time.Duration {
		d := base
		for i := 1; i < attempt && d < maxDelay; i++ {
			d *= 2
		}
		d = min(d, maxDelay)
		half := d / 2
		return half + time.Duration(rand.Int64N(int64(d-half)+1)) //nolint:gosec // jitter, not security
	}
}

// ConstantBackoff always waits d.
func ConstantBackoff(d time.Duration) Backoff {
	return func(int) time.Duration { return d }
}

// BatchResult summarizes one claim/publish/commit cycle, for metrics.
type BatchResult struct {
	Claimed   int           // events claimed from the store
	Published int           // events delivered and marked published
	Failed    int           // events whose publish failed (retried later or dead-lettered)
	Dead      int           // subset of Failed moved to the dead-letter state
	Released  int           // events handed back unattempted (blocked by an earlier failure or out of lease budget)
	Duration  time.Duration // wall time of the whole cycle
}

// Hooks are optional callbacks for metrics and tracing. They run synchronously
// on the worker goroutine, so they must be fast and must not block. A panicking
// hook is recovered and logged; it never takes the worker down. WithHooks may be
// given several times — every set of hooks is called.
type Hooks struct {
	// OnPublished is called for each event after it is marked published.
	OnPublished func(e Event)
	// OnFailed is called for each failed publish attempt. dead reports whether
	// the event was moved to the dead-letter state.
	OnFailed func(e Event, err error, dead bool)
	// OnStoreError is called when a store operation fails. op is one of
	// "claim", "mark_published", "mark_failed", "cleanup".
	OnStoreError func(op string, err error)
	// OnBatch is called after each non-empty batch is committed.
	OnBatch func(r BatchResult)
}

type options struct {
	batchSize       int
	concurrency     int
	pollInterval    time.Duration
	lease           time.Duration
	publishTimeout  time.Duration
	storeTimeout    time.Duration
	backoff         Backoff
	cleanupInterval time.Duration
	retention       time.Duration
	owner           string
	logger          *slog.Logger
	hooks           []Hooks
}

// Option configures a Worker.
type Option func(*options)

// WithBatchSize sets how many events are claimed per poll (default 100).
func WithBatchSize(n int) Option { return func(o *options) { o.batchSize = n } }

// WithConcurrency sets how many key groups are published in parallel when the
// publisher is not a BatchPublisher (default 8).
func WithConcurrency(n int) Option { return func(o *options) { o.concurrency = n } }

// WithPollInterval sets the idle polling interval (default 1s). When a batch is
// full the worker polls again immediately.
func WithPollInterval(d time.Duration) Option { return func(o *options) { o.pollInterval = d } }

// WithLease sets how long claimed events stay locked to this worker (default
// max(30s, 3x publish timeout); never less than 2x publish timeout). The worker
// does not start publishing an event it could not finish well inside the lease:
// such events are released for the next poll without consuming an attempt.
func WithLease(d time.Duration) Option { return func(o *options) { o.lease = d } }

// WithPublishTimeout bounds each Publish/PublishBatch call (default 10s).
func WithPublishTimeout(d time.Duration) Option { return func(o *options) { o.publishTimeout = d } }

// WithStoreTimeout bounds each store call — Claim, MarkPublished, MarkFailed,
// Cleanup (default 30s). Without a bound, a hung database connection would hang
// the worker, and graceful shutdown with it.
func WithStoreTimeout(d time.Duration) Option { return func(o *options) { o.storeTimeout = d } }

// WithBackoff sets the retry delay policy (default ExponentialBackoff(1s, 5m)).
func WithBackoff(b Backoff) Option { return func(o *options) { o.backoff = b } }

// WithCleanup sets how often housekeeping runs (default 1m; 0 disables it) and
// how long published events are retained (default 0 = keep forever).
// Housekeeping also dead-letters events whose lease expired after their last
// attempt, so keep it enabled on at least one worker.
func WithCleanup(interval, retention time.Duration) Option {
	return func(o *options) { o.cleanupInterval, o.retention = interval, retention }
}

// WithWorkerID sets the lease owner name (default host-pid-random). It must be
// unique per running worker.
func WithWorkerID(id string) Option { return func(o *options) { o.owner = id } }

// WithLogger sets the structured logger (default slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithHooks installs metrics/tracing callbacks. It is additive: every Hooks
// value passed via any number of WithHooks options is called.
func WithHooks(h Hooks) Option { return func(o *options) { o.hooks = append(o.hooks, h) } }

func newOptions(opts []Option) options {
	o := options{cleanupInterval: time.Minute}
	for _, opt := range opts {
		opt(&o)
	}
	if o.batchSize <= 0 {
		o.batchSize = 100
	}
	if o.concurrency <= 0 {
		o.concurrency = 8
	}
	if o.pollInterval <= 0 {
		o.pollInterval = time.Second
	}
	if o.publishTimeout <= 0 {
		o.publishTimeout = 10 * time.Second
	}
	if o.storeTimeout <= 0 {
		o.storeTimeout = 30 * time.Second
	}
	if o.lease <= 0 {
		o.lease = max(30*time.Second, 3*o.publishTimeout)
	}
	// A lease shorter than two publish attempts could never finish a batch safely.
	o.lease = max(o.lease, 2*o.publishTimeout)
	if o.backoff == nil {
		o.backoff = ExponentialBackoff(time.Second, 5*time.Minute)
	}
	if o.logger == nil {
		o.logger = slog.Default()
	}
	if o.owner == "" {
		host, _ := os.Hostname()
		o.owner = fmt.Sprintf("%s-%d-%s", host, os.Getpid(), NewID()[24:])
	}
	return o
}
