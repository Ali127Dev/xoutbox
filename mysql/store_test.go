package mysql_test

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/testdb"
	"github.com/Ali127Dev/xoutbox/mysql"
	"github.com/Ali127Dev/xoutbox/storetest"
	_ "github.com/go-sql-driver/mysql"
)

// XOUTBOX_MYSQL_DSN=root:root@tcp(localhost:3306)/outbox
func TestConformance(t *testing.T) {
	dsn := os.Getenv("XOUTBOX_MYSQL_DSN")
	if dsn == "" {
		t.Skip("XOUTBOX_MYSQL_DSN not set")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	storetest.Run(t, testdb.Harness(db, func(table string, cfg storetest.Config) *mysql.Store {
		opts := []mysql.Option{mysql.WithTable(table)}
		if cfg.Ordered {
			opts = append(opts, mysql.WithOrdering())
		}
		if cfg.Deduplicate {
			opts = append(opts, mysql.WithDeduplication())
		}
		return mysql.New(db, opts...)
	}))
}

// Timestamps must not depend on the session time zone.
func TestNonUTCSessionTimeZone(t *testing.T) {
	dsn := os.Getenv("XOUTBOX_MYSQL_DSN")
	if dsn == "" {
		t.Skip("XOUTBOX_MYSQL_DSN not set")
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("mysql", dsn+sep+"time_zone=%27%2B05%3A00%27") // session time_zone = '+05:00'
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	table := testdb.TableName()
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	s := mysql.New(db, mysql.WithTable(table))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(ctx, db, xoutbox.NewEvent("t", "x", nil)); err != nil {
		t.Fatal(err)
	}
	got, err := s.Claim(ctx, "w", 1, time.Minute)
	if err != nil || len(got) != 1 {
		t.Fatalf("event not immediately due under a non-UTC session: %v %v", got, err)
	}
	if d := time.Since(got[0].CreatedAt); d < -time.Minute || d > time.Minute {
		t.Fatalf("CreatedAt off by %v", d)
	}
}
