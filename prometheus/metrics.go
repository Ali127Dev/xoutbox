// Package prometheus exports xoutbox metrics to Prometheus: delivery counters
// and latency histograms fed by worker hooks, plus backlog gauges read from the
// store on every scrape.
//
//	m, err := xprom.NewMetrics(prometheus.DefaultRegisterer)
//	worker := xoutbox.NewWorker(store, pub, xoutbox.WithHooks(m.Hooks()))
//	prometheus.MustRegister(xprom.NewStatsCollector(store))
//
// Exported series (namespace "xoutbox" by default):
//
//	xoutbox_events_published_total{topic}
//	xoutbox_events_failed_total{topic,dead}
//	xoutbox_publish_lag_seconds{topic}          event creation -> confirmed publish
//	xoutbox_batch_duration_seconds              one claim/publish/commit cycle
//	xoutbox_batch_events{result}                claimed / published / failed / released per batch
//	xoutbox_store_errors_total{op}
//	xoutbox_backlog_events{status}              pending / processing / dead (collector)
//	xoutbox_backlog_oldest_due_seconds          delivery lag of the oldest due event (collector)
//	xoutbox_stats_errors_total                  failed Stats scrapes (collector)
package prometheus

import (
	"context"
	"strconv"
	"time"

	"github.com/Ali127Dev/xoutbox"
	prom "github.com/prometheus/client_golang/prometheus"
)

// Option configures NewMetrics and NewStatsCollector.
type Option func(*config)

type config struct {
	namespace     string
	constLabels   prom.Labels
	topicLabel    bool
	lagBuckets    []float64
	batchBuckets  []float64
	scrapeTimeout time.Duration
}

func newConfig(opts []Option) config {
	c := config{
		namespace:     "xoutbox",
		topicLabel:    true,
		lagBuckets:    []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600},
		batchBuckets:  prom.DefBuckets,
		scrapeTimeout: 5 * time.Second,
	}
	for _, o := range opts {
		o(&c)
	}
	return c
}

// WithNamespace sets the metric name prefix (default "xoutbox").
func WithNamespace(ns string) Option { return func(c *config) { c.namespace = ns } }

// WithConstLabels adds constant labels to every series, e.g. {"outbox": "orders"}
// when one process runs several outboxes.
func WithConstLabels(l prom.Labels) Option { return func(c *config) { c.constLabels = l } }

// WithoutTopicLabel drops the per-topic label, for deployments with unbounded
// or very many topics (label cardinality).
func WithoutTopicLabel() Option { return func(c *config) { c.topicLabel = false } }

// WithLagBuckets overrides the publish-lag histogram buckets (seconds).
func WithLagBuckets(b []float64) Option { return func(c *config) { c.lagBuckets = b } }

// WithScrapeTimeout bounds the Stats query run on each scrape (default 5s).
func WithScrapeTimeout(d time.Duration) Option { return func(c *config) { c.scrapeTimeout = d } }

// Metrics holds the worker-side metrics. Create it once per registry.
type Metrics struct {
	cfg         config
	published   *prom.CounterVec
	failed      *prom.CounterVec
	lag         *prom.HistogramVec
	batch       prom.Histogram
	batchEvents *prom.HistogramVec
	storeErrors *prom.CounterVec
}

// NewMetrics creates the metrics and registers them with reg (nil skips
// registration, e.g. to register them yourself).
func NewMetrics(reg prom.Registerer, opts ...Option) (*Metrics, error) {
	c := newConfig(opts)
	topic := []string{"topic"}
	if !c.topicLabel {
		topic = nil
	}
	m := &Metrics{
		cfg: c,
		published: prom.NewCounterVec(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "events_published_total", Help: "Events delivered to the broker and marked published."}, topic),
		failed: prom.NewCounterVec(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "events_failed_total", Help: "Failed publish attempts; dead=true when the event was dead-lettered."},
			append(append([]string{}, topic...), "dead")),
		lag: prom.NewHistogramVec(prom.HistogramOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "publish_lag_seconds", Help: "Time from event creation to confirmed publish.", Buckets: c.lagBuckets}, topic),
		batch: prom.NewHistogram(prom.HistogramOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "batch_duration_seconds", Help: "Duration of one claim/publish/commit cycle.", Buckets: c.batchBuckets}),
		batchEvents: prom.NewHistogramVec(prom.HistogramOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "batch_events", Help: "Events per batch by result.", Buckets: prom.ExponentialBuckets(1, 2, 12)},
			[]string{"result"}),
		storeErrors: prom.NewCounterVec(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "store_errors_total", Help: "Failed store operations by operation."}, []string{"op"}),
	}
	if reg != nil {
		for _, col := range m.Collectors() {
			if err := reg.Register(col); err != nil {
				return nil, err
			}
		}
	}
	return m, nil
}

// Collectors returns every collector, for manual registration.
func (m *Metrics) Collectors() []prom.Collector {
	return []prom.Collector{m.published, m.failed, m.lag, m.batch, m.batchEvents, m.storeErrors}
}

func (m *Metrics) topic(e xoutbox.Event) []string {
	if !m.cfg.topicLabel {
		return nil
	}
	return []string{e.Topic}
}

// Hooks returns worker hooks that feed the metrics. Pass them with
// xoutbox.WithHooks; they combine with any other hooks you install.
func (m *Metrics) Hooks() xoutbox.Hooks {
	return xoutbox.Hooks{
		OnPublished: func(e xoutbox.Event) {
			m.published.WithLabelValues(m.topic(e)...).Inc()
			if !e.CreatedAt.IsZero() {
				m.lag.WithLabelValues(m.topic(e)...).Observe(max(time.Since(e.CreatedAt).Seconds(), 0))
			}
		},
		OnFailed: func(e xoutbox.Event, _ error, dead bool) {
			m.failed.WithLabelValues(append(m.topic(e), strconv.FormatBool(dead))...).Inc()
		},
		OnStoreError: func(op string, _ error) { m.storeErrors.WithLabelValues(op).Inc() },
		OnBatch: func(r xoutbox.BatchResult) {
			m.batch.Observe(r.Duration.Seconds())
			m.batchEvents.WithLabelValues("claimed").Observe(float64(r.Claimed))
			m.batchEvents.WithLabelValues("published").Observe(float64(r.Published))
			m.batchEvents.WithLabelValues("failed").Observe(float64(r.Failed))
			m.batchEvents.WithLabelValues("released").Observe(float64(r.Released))
		},
	}
}

// StatsSource is implemented by every built-in store.
type StatsSource interface {
	Stats(ctx context.Context) (xoutbox.Stats, error)
}

type statsCollector struct {
	src         StatsSource
	timeout     time.Duration
	backlog     *prom.Desc
	oldest      *prom.Desc
	statsErrors prom.Counter
}

// NewStatsCollector returns a collector that queries src.Stats on every scrape
// and exports the backlog gauges. Register it once per outbox table — not once
// per worker — since every worker sees the same table.
func NewStatsCollector(src StatsSource, opts ...Option) prom.Collector {
	c := newConfig(opts)
	return &statsCollector{
		src:     src,
		timeout: c.scrapeTimeout,
		backlog: prom.NewDesc(prom.BuildFQName(c.namespace, "backlog", "events"),
			"Events in the outbox by status.", []string{"status"}, c.constLabels),
		oldest: prom.NewDesc(prom.BuildFQName(c.namespace, "backlog", "oldest_due_seconds"),
			"How long the oldest due pending event has been waiting.", nil, c.constLabels),
		statsErrors: prom.NewCounter(prom.CounterOpts{Namespace: c.namespace, ConstLabels: c.constLabels,
			Name: "stats_errors_total", Help: "Failed backlog Stats queries during scrapes."}),
	}
}

func (s *statsCollector) Describe(ch chan<- *prom.Desc) {
	ch <- s.backlog
	ch <- s.oldest
	s.statsErrors.Describe(ch)
}

func (s *statsCollector) Collect(ch chan<- prom.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	st, err := s.src.Stats(ctx)
	if err != nil {
		s.statsErrors.Inc()
		s.statsErrors.Collect(ch)
		return
	}
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Pending), string(xoutbox.StatusPending))
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Processing), string(xoutbox.StatusProcessing))
	ch <- prom.MustNewConstMetric(s.backlog, prom.GaugeValue, float64(st.Dead), string(xoutbox.StatusDead))
	ch <- prom.MustNewConstMetric(s.oldest, prom.GaugeValue, st.OldestPending.Seconds())
	s.statsErrors.Collect(ch)
}
