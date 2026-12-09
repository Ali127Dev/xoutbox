// Package sqlite is an xoutbox.Store for SQLite 3.35+ using database/sql. It
// works with any driver — modernc.org/sqlite (pure Go) or
// github.com/mattn/go-sqlite3 — and imports none itself.
//
// SQLite allows one writer at a time, so open the database with a busy timeout
// and WAL journaling, otherwise concurrent writers fail with SQLITE_BUSY:
//
//	db, err := sql.Open("sqlite", "file:app.db?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
//
// Timestamps are stored as integer unix microseconds taken from SQLite's own
// clock (millisecond precision). Good fits: single-node services, edge and
// desktop apps, CLIs. For many workers on many hosts, use PostgreSQL or MySQL.
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"strings"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/sqlstore"
)

//go:embed schema.sql
var schema string

const now = "CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER)"

var dialect = sqlstore.Dialect{
	Rebind:        func(q string) string { return q },
	Now:           now,
	Interval:      "?",
	IntervalArg:   func(d time.Duration) any { return d.Microseconds() },
	CreatedMicros: "created_at",
	SecondsSince:  "((" + now + ") - {x}) / 1000000.0",
	DeleteBatch: `DELETE FROM {t} WHERE seq IN (SELECT seq FROM {t}
		WHERE status = 'published' AND published_at < {now} - {dur} LIMIT 1000)`,
	InsertIgnore: " ON CONFLICT (id) DO NOTHING",
	Schema:       schema,
}

// Option configures the store.
type Option = sqlstore.Option

// WithTable sets the table name (default "outbox"). It panics on anything but
// a plain, unqualified SQL identifier.
func WithTable(name string) Option {
	if strings.Contains(name, ".") {
		panic("xoutbox/sqlite: table name must not be schema-qualified: " + name)
	}
	return sqlstore.WithTable(name)
}

// WithOrdering enables strict per-key ordering (head-of-line blocking per Key).
func WithOrdering() Option { return sqlstore.WithOrdering() }

// WithDeduplication makes Insert skip events whose ID already exists.
func WithDeduplication() Option { return sqlstore.WithDeduplication() }

// WithMaxAttempts sets the default attempt limit for new events (default 10).
func WithMaxAttempts(n int) Option { return sqlstore.WithMaxAttempts(n) }

// Store implements xoutbox.Store and xoutbox.Cleaner on SQLite.
type Store struct{ b *sqlstore.Base }

var _ interface {
	xoutbox.Store
	xoutbox.Cleaner
} = (*Store)(nil)

// New creates a store on db. It panics if db is nil or an option is invalid.
func New(db *sql.DB, opts ...Option) *Store { return &Store{sqlstore.New(db, dialect, opts)} }

// Insert writes events through ex — pass your business transaction so the
// events commit or roll back atomically with your data.
func (s *Store) Insert(ctx context.Context, ex xoutbox.Execer, events ...xoutbox.Event) error {
	return s.b.Insert(ctx, ex, events...)
}

// Claim leases due rows in one atomic UPDATE ... RETURNING statement.
func (s *Store) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]xoutbox.Event, error) {
	q := s.b.Q(`UPDATE {t} SET status = 'processing', locked_by = ?, locked_until = {now} + {dur},
		attempts = attempts + 1
		WHERE seq IN (SELECT o.seq FROM {t} o WHERE ` + s.b.Filter() + ` ORDER BY o.seq LIMIT ?)
		RETURNING ` + sqlstore.Cols)
	rows, err := s.b.DB.QueryContext(ctx, q, owner, dialect.IntervalArg(lease), limit)
	if err != nil {
		return nil, err
	}
	return sqlstore.Scan(rows)
}

// MarkPublished marks events as delivered.
func (s *Store) MarkPublished(ctx context.Context, ids []string) error {
	return s.b.MarkPublished(ctx, ids)
}

// MarkFailed records a failed attempt; a no-op if owner no longer holds the lease.
func (s *Store) MarkFailed(ctx context.Context, owner string, f xoutbox.Failure) error {
	return s.b.MarkFailed(ctx, owner, f)
}

// Cleanup dead-letters expired leases of exhausted events and, if retention > 0,
// deletes published events older than retention in batches.
func (s *Store) Cleanup(ctx context.Context, retention time.Duration) (int64, error) {
	return s.b.Cleanup(ctx, retention)
}

// Requeue moves dead events back to pending with a fresh attempt budget.
// With no ids, every dead event is requeued.
func (s *Store) Requeue(ctx context.Context, ids ...string) (int64, error) {
	return s.b.Requeue(ctx, ids...)
}

// Stats returns backlog counters, cheap enough to scrape as metrics.
func (s *Store) Stats(ctx context.Context) (xoutbox.Stats, error) { return s.b.Stats(ctx) }

// Migrate creates the table and indexes if they do not exist.
func (s *Store) Migrate(ctx context.Context) error { return s.b.Migrate(ctx) }

// SchemaSQL returns the DDL for the configured table, for your migration tool.
func (s *Store) SchemaSQL() string { return s.b.SchemaSQL() }
