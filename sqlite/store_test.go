package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/Ali127Dev/xoutbox/internal/testdb"
	"github.com/Ali127Dev/xoutbox/sqlite"
	"github.com/Ali127Dev/xoutbox/storetest"
	_ "modernc.org/sqlite"
)

func TestConformance(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "outbox.db") + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	storetest.Run(t, testdb.Harness(db, func(table string, cfg storetest.Config) *sqlite.Store {
		opts := []sqlite.Option{sqlite.WithTable(table)}
		if cfg.Ordered {
			opts = append(opts, sqlite.WithOrdering())
		}
		if cfg.Deduplicate {
			opts = append(opts, sqlite.WithDeduplication())
		}
		return sqlite.New(db, opts...)
	}))
}

func TestQualifiedTableRejected(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	sqlite.WithTable("main.outbox")
}
