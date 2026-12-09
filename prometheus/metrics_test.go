package prometheus_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/memstore"
	xprom "github.com/Ali127Dev/xoutbox/prometheus"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsFromWorker(t *testing.T) {
	reg := prom.NewPedanticRegistry()
	m, err := xprom.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	s := memstore.New()
	ctx := context.Background()
	_ = s.Insert(ctx, xoutbox.NewEvent("orders", "x", nil), xoutbox.NewEvent("orders", "bad", nil))
	pub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
		if e.Type == "bad" {
			return xoutbox.Permanent(errors.New("nope"))
		}
		return nil
	})
	if _, err := xoutbox.NewWorker(s, pub, xoutbox.WithHooks(m.Hooks())).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(xprom.NewStatsCollector(s)); err != nil {
		t.Fatal(err)
	}

	want := `
# HELP xoutbox_events_published_total Events delivered to the broker and marked published.
# TYPE xoutbox_events_published_total counter
xoutbox_events_published_total{topic="orders"} 1
# HELP xoutbox_events_failed_total Failed publish attempts; dead=true when the event was dead-lettered.
# TYPE xoutbox_events_failed_total counter
xoutbox_events_failed_total{dead="true",topic="orders"} 1
# HELP xoutbox_backlog_events Events in the outbox by status.
# TYPE xoutbox_backlog_events gauge
xoutbox_backlog_events{status="dead"} 1
xoutbox_backlog_events{status="pending"} 0
xoutbox_backlog_events{status="processing"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
		"xoutbox_events_published_total", "xoutbox_events_failed_total", "xoutbox_backlog_events"); err != nil {
		t.Fatal(err)
	}
	if n := testutil.CollectAndCount(reg, "xoutbox_publish_lag_seconds", "xoutbox_batch_duration_seconds"); n != 2 {
		t.Fatalf("histograms collected: %d", n)
	}
	if problems, err := testutil.GatherAndLint(reg); err != nil || len(problems) > 0 {
		t.Fatalf("lint: %v %v", problems, err)
	}
}

type failingStats struct{}

func (failingStats) Stats(context.Context) (xoutbox.Stats, error) {
	return xoutbox.Stats{}, errors.New("db down")
}

func TestStatsCollectorCountsErrors(t *testing.T) {
	reg := prom.NewPedanticRegistry()
	reg.MustRegister(xprom.NewStatsCollector(failingStats{}, xprom.WithNamespace("app")))
	want := `
# HELP app_stats_errors_total Failed backlog Stats queries during scrapes.
# TYPE app_stats_errors_total counter
app_stats_errors_total 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "app_stats_errors_total"); err != nil {
		t.Fatal(err)
	}
}

func TestWithoutTopicLabelAndDuplicateRegistration(t *testing.T) {
	reg := prom.NewRegistry()
	m, err := xprom.NewMetrics(reg, xprom.WithoutTopicLabel())
	if err != nil {
		t.Fatal(err)
	}
	m.Hooks().OnPublished(xoutbox.NewEvent("t", "x", nil))
	m.Hooks().OnFailed(xoutbox.NewEvent("t", "x", nil), errors.New("x"), false)
	if _, err := xprom.NewMetrics(reg); err == nil {
		t.Fatal("duplicate registration must fail")
	}
}
