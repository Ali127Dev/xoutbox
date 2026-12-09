// Package storetest is the conformance suite every xoutbox store must pass.
// The built-in postgres, mysql, sqlite and memstore stores run it in their own
// tests; run it against your own xoutbox.Store implementation the same way:
//
//	func TestConformance(t *testing.T) {
//	    storetest.Run(t, storetest.Harness[*mystore.Store]{
//	        New: func(t *testing.T, cfg storetest.Config) *mystore.Store { ... },
//	        Insert: func(ctx context.Context, s *mystore.Store, events ...xoutbox.Event) error {
//	            return s.Insert(ctx, events...)
//	        },
//	    })
//	}
package storetest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
)

// Store is what the suite exercises: the worker-facing contract plus the
// operational methods every built-in store provides.
type Store interface {
	xoutbox.Store
	xoutbox.Cleaner
	Requeue(ctx context.Context, ids ...string) (int64, error)
	Stats(ctx context.Context) (xoutbox.Stats, error)
}

// Config describes the store a subtest needs.
type Config struct {
	Ordered     bool // strict per-key ordering (WithOrdering)
	Deduplicate bool // skip duplicate IDs on insert (WithDeduplication)
}

// Harness adapts a store implementation to the suite.
type Harness[S Store] struct {
	// New returns a fresh, empty store configured per cfg. It is called once per
	// subtest; register any teardown with t.Cleanup.
	New func(t *testing.T, cfg Config) S
	// Insert inserts events, committed immediately.
	Insert func(ctx context.Context, s S, events ...xoutbox.Event) error
	// InsertRolledBack, if set, inserts events inside a transaction and rolls it
	// back. Stores that join the caller's transaction must provide it.
	InsertRolledBack func(ctx context.Context, s S, events ...xoutbox.Event) error
}

// Run executes the conformance suite. It takes a few seconds: lease expiry is
// exercised with real (short) timeouts.
func Run[S Store](t *testing.T, h Harness[S]) {
	t.Helper()
	ctx := context.Background()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	insert := func(t *testing.T, s S, events ...xoutbox.Event) {
		t.Helper()
		must(t, h.Insert(ctx, s, events...))
	}
	claim := func(t *testing.T, s S, owner string, limit int, lease time.Duration) []xoutbox.Event {
		t.Helper()
		got, err := s.Claim(ctx, owner, limit, lease)
		must(t, err)
		return got
	}

	t.Run("insert and claim round trip", func(t *testing.T) {
		s := h.New(t, Config{})
		e := xoutbox.NewEvent("orders", "order.created", []byte("hi")).WithKey("k").WithHeader("h", "v")
		insert(t, s, e, xoutbox.NewEvent("orders", "y", nil))

		got := claim(t, s, "w1", 10, time.Minute)
		if len(got) != 2 || got[0].ID != e.ID || got[0].Topic != "orders" || got[0].Type != "order.created" ||
			got[0].Headers["h"] != "v" || got[0].Key != "k" || string(got[0].Payload) != "hi" ||
			got[0].Attempts != 1 || got[0].MaxAttempts != 10 || time.Since(got[0].CreatedAt) > time.Minute {
			t.Fatalf("unexpected claim %+v", got)
		}
		if got[1].Payload == nil {
			t.Fatal("nil payload must come back as an empty slice")
		}
		if again := claim(t, s, "w2", 10, time.Minute); len(again) != 0 {
			t.Fatal("leased events claimed twice")
		}
	})

	if h.InsertRolledBack != nil {
		t.Run("rolled back insert is invisible", func(t *testing.T) {
			s := h.New(t, Config{})
			must(t, h.InsertRolledBack(ctx, s, xoutbox.NewEvent("t", "x", nil)))
			if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
				t.Fatalf("rolled back event claimed: %+v", got)
			}
		})
	}

	t.Run("mark failed respects lease owner", func(t *testing.T) {
		s := h.New(t, Config{})
		e := xoutbox.NewEvent("t", "x", nil)
		insert(t, s, e)
		claim(t, s, "w1", 10, time.Minute)
		// A worker that lost the lease must not be able to touch the row.
		must(t, s.MarkFailed(ctx, "intruder", xoutbox.Failure{ID: e.ID, Attempts: 1}))
		if got := claim(t, s, "w2", 10, time.Minute); len(got) != 0 {
			t.Fatal("MarkFailed by a non-owner released the lease")
		}
		must(t, s.MarkFailed(ctx, "w1", xoutbox.Failure{ID: e.ID, Attempts: 1, Error: "x"}))
		got := claim(t, s, "w2", 10, time.Minute)
		if len(got) != 1 || got[0].ID != e.ID || got[0].Attempts != 2 {
			t.Fatalf("retry claim %+v", got)
		}
	})

	t.Run("mark failed accepts any error text", func(t *testing.T) {
		s := h.New(t, Config{})
		e := xoutbox.NewEvent("t", "x", nil)
		insert(t, s, e)
		claim(t, s, "w", 1, time.Minute)
		nasty := "bad \xff\xfe utf8, nul \x00 byte, " + strings.Repeat("é", 3000)
		must(t, s.MarkFailed(ctx, "w", xoutbox.Failure{ID: e.ID, Attempts: 1, Error: nasty}))
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 1 {
			t.Fatal("event not retryable after MarkFailed with unusual error text")
		}
	})

	t.Run("released events keep their attempt budget", func(t *testing.T) {
		s := h.New(t, Config{})
		e := xoutbox.NewEvent("t", "x", nil)
		insert(t, s, e)
		claim(t, s, "w", 1, time.Minute)
		must(t, s.MarkFailed(ctx, "w", xoutbox.Failure{ID: e.ID, Attempts: 0, Error: "released"}))
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 1 || got[0].Attempts != 1 {
			t.Fatalf("released event attempts: %+v", got)
		}
	})

	t.Run("deduplication", func(t *testing.T) {
		s := h.New(t, Config{Deduplicate: true})
		e := xoutbox.NewEvent("t", "x", []byte("first"))
		dup := e
		dup.Payload = []byte("second")
		insert(t, s, e, xoutbox.NewEvent("t", "y", nil))
		insert(t, s, dup, xoutbox.NewEvent("t", "z", nil))
		got := claim(t, s, "w", 10, time.Minute)
		if len(got) != 3 || string(got[0].Payload) != "first" {
			t.Fatalf("dedupe claim %d %+v", len(got), got)
		}
	})

	t.Run("duplicate id fails without deduplication", func(t *testing.T) {
		s := h.New(t, Config{})
		e := xoutbox.NewEvent("t", "x", nil)
		insert(t, s, e)
		if err := h.Insert(ctx, s, e); err == nil {
			t.Fatal("duplicate id accepted")
		}
	})

	t.Run("empty topic is stored", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, xoutbox.NewEvent("", "x", nil))
		got := claim(t, s, "w", 1, time.Minute)
		if len(got) != 1 || got[0].Topic != "" {
			t.Fatalf("claim %+v", got)
		}
	})

	t.Run("missing id is generated", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, xoutbox.Event{Topic: "t"})
		got := claim(t, s, "w", 1, time.Minute)
		if len(got) != 1 || len(got[0].ID) != 36 {
			t.Fatalf("claim %+v", got)
		}
	})

	t.Run("lease expiry", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, xoutbox.NewEvent("t", "x", nil))
		got := claim(t, s, "w1", 1, 50*time.Millisecond)
		time.Sleep(150 * time.Millisecond)
		again := claim(t, s, "w2", 1, time.Minute)
		if len(got) != 1 || len(again) != 1 || again[0].Attempts != 2 {
			t.Fatal("expired lease not reclaimed")
		}
	})

	t.Run("delay and backoff", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, xoutbox.NewEvent("t", "x", nil).WithDelay(time.Hour))
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("delayed event claimed early")
		}
		e := xoutbox.NewEvent("t", "y", nil)
		insert(t, s, e)
		claim(t, s, "w", 10, time.Minute)
		must(t, s.MarkFailed(ctx, "w", xoutbox.Failure{ID: e.ID, Attempts: 1, Delay: time.Hour, Error: "x"}))
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 0 {
			t.Fatal("backing-off event claimed early")
		}
	})

	t.Run("ordering", func(t *testing.T) {
		s := h.New(t, Config{Ordered: true})
		a, b := xoutbox.NewEvent("t", "1", nil).WithKey("k"), xoutbox.NewEvent("t", "2", nil).WithKey("k")
		insert(t, s, a, b, xoutbox.NewEvent("t", "3", nil))
		got := claim(t, s, "w", 10, time.Minute)
		if len(got) != 2 || got[0].ID != a.ID {
			t.Fatalf("ordered claim %+v", got)
		}
		must(t, s.MarkFailed(ctx, "w", xoutbox.Failure{ID: a.ID, Attempts: 1, Error: "x"}))
		got = claim(t, s, "w", 10, time.Minute)
		if len(got) != 1 || got[0].ID != a.ID {
			t.Fatalf("head must be retried before its successor: %+v", got)
		}
		must(t, s.MarkPublished(ctx, []string{a.ID}))
		got = claim(t, s, "w", 10, time.Minute)
		if len(got) != 1 || got[0].ID != b.ID {
			t.Fatalf("second ordered claim %+v", got)
		}
	})

	t.Run("dead requeue stats cleanup", func(t *testing.T) {
		s := h.New(t, Config{})
		e, f := xoutbox.NewEvent("t", "x", nil), xoutbox.NewEvent("t", "y", nil)
		insert(t, s, e, f, xoutbox.NewEvent("t", "z", nil).WithDelay(time.Hour))
		got := claim(t, s, "w", 10, time.Minute)
		if len(got) != 2 {
			t.Fatalf("claim %+v", got)
		}
		must(t, s.MarkFailed(ctx, "w", xoutbox.Failure{ID: e.ID, Attempts: 1, Dead: true, Error: "bad"}))
		must(t, s.MarkPublished(ctx, []string{f.ID}))
		st, err := s.Stats(ctx)
		must(t, err)
		if st.Dead != 1 || st.Pending != 1 || st.Processing != 0 || st.OldestPending != 0 {
			t.Fatalf("stats %+v (a future-scheduled event must not count as lag)", st)
		}
		n, err := s.Requeue(ctx, "unknown-id")
		must(t, err)
		if n != 0 {
			t.Fatal("requeue of unknown id")
		}
		n, err = s.Requeue(ctx, e.ID)
		must(t, err)
		if n != 1 {
			t.Fatal("requeue by id")
		}
		time.Sleep(20 * time.Millisecond)
		deleted, err := s.Cleanup(ctx, time.Millisecond)
		must(t, err)
		st, err = s.Stats(ctx)
		must(t, err)
		if deleted != 1 || st.Pending != 2 || st.OldestPending <= 0 {
			t.Fatalf("deleted=%d stats=%+v", deleted, st)
		}
		if got := claim(t, s, "w", 10, time.Minute); len(got) != 1 || got[0].ID != e.ID || got[0].Attempts != 1 {
			t.Fatalf("requeued event must restart its attempt budget: %+v", got)
		}
	})

	t.Run("reaper", func(t *testing.T) {
		s := h.New(t, Config{})
		insert(t, s, xoutbox.NewEvent("t", "x", nil).WithMaxAttempts(1))
		claim(t, s, "w", 1, 20*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
		if got := claim(t, s, "w", 1, time.Minute); len(got) != 0 {
			t.Fatal("exhausted event re-claimed after lease expiry")
		}
		_, err := s.Cleanup(ctx, 0)
		must(t, err)
		if st, _ := s.Stats(ctx); st.Dead != 1 {
			t.Fatalf("poison event not reaped: %+v", st)
		}
	})

	t.Run("large batches", func(t *testing.T) {
		s := h.New(t, Config{})
		events := make([]xoutbox.Event, 2500)
		ids := make([]string, len(events))
		for i := range events {
			events[i] = xoutbox.NewEvent("t", "x", nil)
			ids[i] = events[i].ID
		}
		insert(t, s, events...)
		got := claim(t, s, "w", 3000, time.Minute)
		if len(got) != len(events) {
			t.Fatalf("claimed %d/%d", len(got), len(events))
		}
		must(t, s.MarkPublished(ctx, ids))
		if st, _ := s.Stats(ctx); st.Pending+st.Processing != 0 {
			t.Fatalf("stats after publishing all: %+v", st)
		}
	})

	t.Run("concurrent workers deliver each event once", func(t *testing.T) {
		s := h.New(t, Config{})
		const total = 300
		events := make([]xoutbox.Event, total)
		for i := range events {
			events[i] = xoutbox.NewEvent("t", "x", nil)
		}
		insert(t, s, events...)
		var (
			mu   sync.Mutex
			seen = map[string]int{}
		)
		pub := xoutbox.PublisherFunc(func(_ context.Context, e xoutbox.Event) error {
			mu.Lock()
			seen[e.ID]++
			mu.Unlock()
			return nil
		})
		var wg sync.WaitGroup
		var failed atomic.Bool
		for i := range 4 {
			w := xoutbox.NewWorker(s, pub, xoutbox.WithBatchSize(25), xoutbox.WithWorkerID(fmt.Sprint("w", i)))
			wg.Go(func() {
				for {
					n, err := w.RunOnce(ctx)
					if err != nil {
						failed.Store(true)
						t.Error(err)
						return
					}
					if n == 0 {
						return
					}
				}
			})
		}
		wg.Wait()
		if failed.Load() {
			return
		}
		if len(seen) != total {
			t.Fatalf("delivered %d/%d", len(seen), total)
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("%s delivered %d times", id, n)
			}
		}
	})
}
