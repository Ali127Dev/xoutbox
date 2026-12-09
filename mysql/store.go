// Package mysql is an xoutbox.Store for MySQL 8.0.13+ / MariaDB 10.6+ using
// database/sql.
//
// All timestamps are UTC (UTC_TIMESTAMP), so neither the server's nor the
// session's time_zone — nor a daylight-saving change — can shift when events
// become due or when leases expire. DATETIME columns therefore hold UTC values.
package mysql

import (
	"context"
	"database/sql"
	_ "embed"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/sqlstore"
)

//go:embed schema.sql
var schema string

var dialect = sqlstore.Dialect{
	Rebind:        func(q string) string { return q },
	Now:           "UTC_TIMESTAMP(6)",
	Interval:      "INTERVAL ? MICROSECOND",
	IntervalArg:   func(d time.Duration) any { return d.Microseconds() },
	CreatedMicros: "TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', created_at)",
	SecondsSince:  "TIMESTAMPDIFF(MICROSECOND, {x}, UTC_TIMESTAMP(6)) / 1000000.0",
	DeleteBatch: `DELETE FROM {t} WHERE status = 'published'
		AND published_at < UTC_TIMESTAMP(6) - {dur} ORDER BY published_at LIMIT 1000`,
	InsertIgnore: " ON DUPLICATE KEY UPDATE id = id",
	Schema:       schema,
}

// Option configures the store.
type Option = sqlstore.Option

// WithTable sets the table name, optionally database-qualified (default "outbox").
// It panics on anything but a plain or qualified SQL identifier.
func WithTable(name string) Option { return sqlstore.WithTable(name) }

// WithOrdering enables strict per-key ordering (head-of-line blocking per Key).
func WithOrdering() Option { return sqlstore.WithOrdering() }

// WithDeduplication makes Insert skip events whose ID already exists, so
// deterministic IDs can be inserted repeatedly.
func WithDeduplication() Option { return sqlstore.WithDeduplication() }

// WithMaxAttempts sets the default attempt limit for new events (default 10).
func WithMaxAttempts(n int) Option { return sqlstore.WithMaxAttempts(n) }

// Store implements xoutbox.Store and xoutbox.Cleaner on MySQL / MariaDB.
type Store struct{ b *sqlstore.Base }

var _ interface {
	xoutbox.Store
	xoutbox.Cleaner
} = (*Store)(nil)

// New creates a store on db. It panics if db is nil or an option is invalid.
func New(db *sql.DB, opts ...Option) *Store { return &Store{sqlstore.New(db, dialect, opts)} }

// Insert writes events through ex — pass your business transaction so the
// events commit or roll back atomically with your data. Events without an ID
// get a fresh UUIDv7.
func (s *Store) Insert(ctx context.Context, ex xoutbox.Execer, events ...xoutbox.Event) error {
	return s.b.Insert(ctx, ex, events...)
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

// Claim leases due rows inside a short transaction using FOR UPDATE SKIP LOCKED.
func (s *Store) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]xoutbox.Event, error) {
	tx, err := s.b.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() //nolint:errcheck

	rows, err := tx.QueryContext(ctx, s.b.Q(`SELECT o.seq FROM {t} o WHERE `+s.b.Filter()+`
		ORDER BY o.seq LIMIT ? FOR UPDATE SKIP LOCKED`), limit)
	if err != nil {
		return nil, err
	}
	var seqs []any
	for rows.Next() {
		var seq uint64
		if err := rows.Scan(&seq); err != nil {
			rows.Close()
			return nil, err
		}
		seqs = append(seqs, seq)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(seqs) == 0 {
		return nil, tx.Commit()
	}

	in := sqlstore.Placeholders(len(seqs))
	args := append([]any{owner, dialect.IntervalArg(lease)}, seqs...)
	if _, err := tx.ExecContext(ctx, s.b.Q(`UPDATE {t} SET status = 'processing', locked_by = ?,
		locked_until = {now} + {dur}, attempts = attempts + 1 WHERE seq IN (`+in+`)`), args...); err != nil {
		return nil, err
	}
	rows, err = tx.QueryContext(ctx, s.b.Q(`SELECT `+sqlstore.Cols+` FROM {t} WHERE seq IN (`+in+`)`), seqs...)
	if err != nil {
		return nil, err
	}
	events, err := sqlstore.Scan(rows)
	if err != nil {
		return nil, err
	}
	return events, tx.Commit()
}
