package memstore_test

import (
	"context"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/memstore"
	"github.com/Ali127Dev/xoutbox/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, storetest.Harness[*memstore.Store]{
		New: func(_ *testing.T, cfg storetest.Config) *memstore.Store {
			var opts []memstore.Option
			if cfg.Ordered {
				opts = append(opts, memstore.WithOrdering())
			}
			if cfg.Deduplicate {
				opts = append(opts, memstore.WithDeduplication())
			}
			return memstore.New(opts...)
		},
		Insert: func(ctx context.Context, s *memstore.Store, events ...xoutbox.Event) error {
			return s.Insert(ctx, events...)
		},
	})
}

func TestInsertIsAtomic(t *testing.T) {
	s := memstore.New()
	e := xoutbox.NewEvent("t", "x", nil)
	if err := s.Insert(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(context.Background(), xoutbox.NewEvent("t", "y", nil), e); err == nil {
		t.Fatal("duplicate accepted")
	}
	if n := len(s.Records()); n != 1 {
		t.Fatalf("failed insert left %d records", n)
	}
}
