package postgres_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/testdb"
	"github.com/Ali127Dev/xoutbox/postgres"
	"github.com/Ali127Dev/xoutbox/storetest"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// XOUTBOX_POSTGRES_DSN=postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
func open(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("XOUTBOX_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("XOUTBOX_POSTGRES_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, dsn
}

func options(table string, cfg storetest.Config) []postgres.Option {
	opts := []postgres.Option{postgres.WithTable(table)}
	if cfg.Ordered {
		opts = append(opts, postgres.WithOrdering())
	}
	if cfg.Deduplicate {
		opts = append(opts, postgres.WithDeduplication())
	}
	return opts
}

func TestConformance(t *testing.T) {
	db, _ := open(t)
	storetest.Run(t, testdb.Harness(db, func(table string, cfg storetest.Config) *postgres.Store {
		return postgres.New(db, options(table, cfg)...)
	}))
}

func TestSchemaQualifiedTable(t *testing.T) {
	db, _ := open(t)
	ctx := context.Background()
	if _, err := db.ExecContext(context.Background(), "CREATE SCHEMA IF NOT EXISTS xoutbox_it"); err != nil {
		t.Fatal(err)
	}
	table := "xoutbox_it." + testdb.TableName()
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	s := postgres.New(db, postgres.WithTable(table))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(ctx, db, xoutbox.NewEvent("t", "x", nil)); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Claim(ctx, "w", 10, time.Minute); err != nil || len(got) != 1 {
		t.Fatalf("claim = %v, %v", got, err)
	}
}

// Insert must work through a native pgx transaction via xoutbox.ExecFunc.
func TestInsertWithNativePgx(t *testing.T) {
	db, dsn := open(t)
	ctx := context.Background()
	table := testdb.TableName()
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE "+table) })
	s := postgres.New(db, postgres.WithTable(table))
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec := xoutbox.ExecFunc(func(ctx context.Context, q string, args ...any) (sql.Result, error) {
		_, err := tx.Exec(ctx, q, args...)
		return nil, err
	})
	e := xoutbox.NewEvent("t", "x", []byte("p")).WithHeader("h", "v").WithDelay(time.Millisecond)
	if err := s.Insert(ctx, exec, e); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	got, err := s.Claim(ctx, "w", 1, time.Minute)
	if err != nil || len(got) != 1 || got[0].ID != e.ID || got[0].Headers["h"] != "v" {
		t.Fatalf("claim = %+v, %v", got, err)
	}
}
