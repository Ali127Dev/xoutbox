// Package testdb shares setup code between the SQL store tests.
package testdb

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/storetest"
)

var seq atomic.Int64

// TableName returns a table name unique to this test run.
func TableName() string {
	return fmt.Sprintf("outbox_test_%d_%d", time.Now().UnixNano()%1e6, seq.Add(1))
}

// SQLStore is the API shared by the SQL stores.
type SQLStore interface {
	storetest.Store
	Insert(ctx context.Context, ex xoutbox.Execer, events ...xoutbox.Event) error
	Migrate(ctx context.Context) error
}

// Harness builds a storetest harness for a SQL store. newStore receives the
// unique table name and the requested configuration.
func Harness[S SQLStore](db *sql.DB, newStore func(table string, cfg storetest.Config) S) storetest.Harness[S] {
	return storetest.Harness[S]{
		New: func(t *testing.T, cfg storetest.Config) S {
			t.Helper()
			name := TableName()
			s := newStore(name, cfg)
			for range 2 { // Migrate must be idempotent
				if err := s.Migrate(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+name) })
			return s
		},
		Insert: func(ctx context.Context, s S, events ...xoutbox.Event) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			if err := s.Insert(ctx, tx, events...); err != nil {
				_ = tx.Rollback()
				return err
			}
			return tx.Commit()
		},
		InsertRolledBack: func(ctx context.Context, s S, events ...xoutbox.Event) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			if err := s.Insert(ctx, tx, events...); err != nil {
				_ = tx.Rollback()
				return err
			}
			return tx.Rollback()
		},
	}
}
