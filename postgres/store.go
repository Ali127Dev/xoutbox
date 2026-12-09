// Package postgres is an xoutbox.Store for PostgreSQL 12+ using database/sql
// (works with pgx/stdlib and lib/pq). Insert also accepts a native pgx
// transaction through xoutbox.ExecFunc.
package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"strconv"
	"strings"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/internal/sqlstore"
)

//go:embed schema.sql
var schema string

var dialect = sqlstore.Dialect{
	Rebind:        rebind,
	Now:           "NOW()",
	Interval:      "(?::double precision * INTERVAL '1 millisecond')",
	IntervalArg:   func(d time.Duration) any { return float64(d) / float64(time.Millisecond) },
	CreatedMicros: "(EXTRACT(EPOCH FROM created_at) * 1000000)::bigint",
	SecondsSince:  "EXTRACT(EPOCH FROM (NOW() - {x}))::double precision",
	DeleteBatch: `DELETE FROM {t} WHERE seq IN (SELECT seq FROM {t}
		WHERE status = 'published' AND published_at < NOW() - {dur} LIMIT 1000)`,
	InsertIgnore: " ON CONFLICT (id) DO NOTHING",
	Notify:       "SELECT pg_notify(?, '')",
	Schema:       schema,
}

// Option configures the store.
type Option = sqlstore.Option

// WithTable sets the table name, optionally schema-qualified (default "outbox").
// It panics on anything but a plain or schema-qualified SQL identifier.
func WithTable(name string) Option { return sqlstore.WithTable(name) }

// WithOrdering enables strict per-key ordering: an event is not claimed while an
// older event with the same Key is pending or in flight (head-of-line blocking).
func WithOrdering() Option { return sqlstore.WithOrdering() }

// WithDeduplication makes Insert skip events whose ID already exists
// (ON CONFLICT DO NOTHING), so deterministic IDs can be inserted repeatedly.
func WithDeduplication() Option { return sqlstore.WithDeduplication() }

// WithMaxAttempts sets the default attempt limit for new events (default 10).
func WithMaxAttempts(n int) Option { return sqlstore.WithMaxAttempts(n) }

// WithNotify makes Insert also run pg_notify(channel) in the same transaction.
// PostgreSQL delivers the notification only when the transaction commits, so
// workers subscribed with package postgres/pgnotify wake up the moment events
// become visible — across processes — instead of waiting for the next poll.
func WithNotify(channel string) Option { return sqlstore.WithNotify(channel) }

// Store implements xoutbox.Store and xoutbox.Cleaner on PostgreSQL.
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

// Claim atomically leases due rows in a single round trip using FOR UPDATE SKIP LOCKED.
func (s *Store) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]xoutbox.Event, error) {
	q := s.b.Q(`WITH c AS (
		SELECT o.seq AS claim_seq FROM {t} o WHERE ` + s.b.Filter() + `
		ORDER BY o.seq LIMIT ? FOR UPDATE SKIP LOCKED)
	UPDATE {t} SET status = 'processing', locked_by = ?, locked_until = {now} + {dur}, attempts = attempts + 1
	FROM c WHERE seq = c.claim_seq
	RETURNING ` + sqlstore.Cols)
	rows, err := s.b.DB.QueryContext(ctx, q, limit, owner, dialect.IntervalArg(lease))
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

// rebind turns ? placeholders into $1, $2, ... The library's own SQL never
// contains a literal "?", so a plain scan is sufficient.
func rebind(q string) string {
	var sb strings.Builder
	sb.Grow(len(q) + 16)
	n := 0
	for i := 0; i < len(q); i++ {
		if q[i] == '?' {
			n++
			sb.WriteString("$" + strconv.Itoa(n))
			continue
		}
		sb.WriteByte(q[i])
	}
	return sb.String()
}
