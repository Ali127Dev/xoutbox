// Package memstore is an in-memory xoutbox.Store for tests, examples and local
// development. It implements the full store contract — leases, attempts,
// ordering, de-duplication, dead-lettering, cleanup, requeue and stats — and
// passes the same conformance suite (package storetest) as the SQL stores.
//
// It is not durable: events live only as long as the process, and it cannot
// join your database transaction. Do not use it in production.
package memstore

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Ali127Dev/xoutbox"
)

// ErrDuplicateID is returned by Insert when an event ID already exists and
// de-duplication is off.
var ErrDuplicateID = errors.New("memstore: duplicate event id")

type row struct {
	seq         int64
	e           xoutbox.Event
	status      xoutbox.Status
	owner       string
	lockedUntil time.Time
	availableAt time.Time
	publishedAt time.Time
	lastError   string
}

// Store is an in-memory outbox. The zero value is not usable; call New.
type Store struct {
	mu          sync.Mutex
	rows        []*row // insertion order
	byID        map[string]*row
	seq         int64
	ordered     bool
	dedupe      bool
	maxAttempts int
}

var _ interface {
	xoutbox.Store
	xoutbox.Cleaner
} = (*Store)(nil)

// Option configures the store.
type Option func(*Store)

// WithOrdering enables strict per-key ordering (see postgres.WithOrdering).
func WithOrdering() Option { return func(s *Store) { s.ordered = true } }

// WithDeduplication makes Insert skip events whose ID already exists.
func WithDeduplication() Option { return func(s *Store) { s.dedupe = true } }

// WithMaxAttempts sets the default attempt limit for new events (default 10).
func WithMaxAttempts(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.maxAttempts = n
		}
	}
}

// New creates an empty store.
func New(opts ...Option) *Store {
	s := &Store{byID: map[string]*row{}, maxAttempts: 10}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Insert adds events atomically: either all are added or, on a duplicate ID
// without de-duplication, none are.
func (s *Store) Insert(_ context.Context, events ...xoutbox.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	batch := make(map[string]bool, len(events))
	prepared := make([]xoutbox.Event, 0, len(events))
	for _, e := range events {
		if e.ID == "" {
			e.ID = xoutbox.NewID()
		}
		if _, exists := s.byID[e.ID]; exists || batch[e.ID] {
			if s.dedupe {
				continue
			}
			return ErrDuplicateID
		}
		batch[e.ID] = true
		prepared = append(prepared, e)
	}
	for _, e := range prepared {
		if e.Payload == nil {
			e.Payload = []byte{}
		}
		if e.MaxAttempts <= 0 {
			e.MaxAttempts = s.maxAttempts
		}
		e.Headers = cloneHeaders(e.Headers)
		e.Attempts, e.CreatedAt = 0, now
		avail := now
		if !e.AvailableAt.IsZero() && e.AvailableAt.After(now) {
			avail = e.AvailableAt
		}
		e.AvailableAt = time.Time{}
		s.seq++
		r := &row{seq: s.seq, e: e, status: xoutbox.StatusPending, availableAt: avail}
		s.rows = append(s.rows, r)
		s.byID[e.ID] = r
	}
	return nil
}

// Claim leases up to limit due events to owner.
func (s *Store) Claim(_ context.Context, owner string, limit int, lease time.Duration) ([]xoutbox.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	var out []xoutbox.Event
	blocked := map[string]bool{} // keys with an older pending/processing event (ordered mode)
	for _, r := range s.rows {
		if len(out) >= limit {
			break
		}
		active := r.status == xoutbox.StatusPending || r.status == xoutbox.StatusProcessing
		due := (r.status == xoutbox.StatusPending && !r.availableAt.After(now)) ||
			(r.status == xoutbox.StatusProcessing && r.lockedUntil.Before(now) && r.e.Attempts < r.e.MaxAttempts)
		if s.ordered && r.e.Key != "" {
			if blocked[r.e.Key] {
				continue
			}
			if active {
				blocked[r.e.Key] = true
			}
		}
		if !due {
			continue
		}
		r.status, r.owner, r.lockedUntil = xoutbox.StatusProcessing, owner, now.Add(lease)
		r.e.Attempts++
		out = append(out, copyEvent(r.e))
	}
	return out, nil
}

// MarkPublished marks events as delivered.
func (s *Store) MarkPublished(_ context.Context, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for _, id := range ids {
		if r, ok := s.byID[id]; ok {
			r.status, r.publishedAt, r.owner, r.lockedUntil, r.lastError = xoutbox.StatusPublished, now, "", time.Time{}, ""
		}
	}
	return nil
}

// MarkFailed records a failed attempt if owner still holds the lease.
func (s *Store) MarkFailed(_ context.Context, owner string, f xoutbox.Failure) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.byID[f.ID]
	if !ok || r.owner != owner || r.status != xoutbox.StatusProcessing {
		return nil
	}
	r.status = xoutbox.StatusPending
	if f.Dead {
		r.status = xoutbox.StatusDead
	}
	r.e.Attempts = max(f.Attempts, 0)
	r.lastError = f.Error
	r.availableAt = time.Now().Add(max(f.Delay, 0))
	r.owner, r.lockedUntil = "", time.Time{}
	return nil
}

// Cleanup dead-letters expired leases of exhausted events and deletes published
// events older than retention (if > 0).
func (s *Store) Cleanup(_ context.Context, retention time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var deleted int64
	kept := s.rows[:0]
	for _, r := range s.rows {
		if r.status == xoutbox.StatusProcessing && r.lockedUntil.Before(now) && r.e.Attempts >= r.e.MaxAttempts {
			r.status, r.owner, r.lockedUntil, r.lastError = xoutbox.StatusDead, "", time.Time{}, "lease expired after max attempts"
		}
		if retention > 0 && r.status == xoutbox.StatusPublished && r.publishedAt.Before(now.Add(-retention)) {
			delete(s.byID, r.e.ID)
			deleted++
			continue
		}
		kept = append(kept, r)
	}
	clear(s.rows[len(kept):])
	s.rows = kept
	return deleted, nil
}

// Requeue moves dead events back to pending with a fresh attempt budget.
// With no ids, every dead event is requeued.
func (s *Store) Requeue(_ context.Context, ids ...string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var n int64
	requeue := func(r *row) {
		if r.status == xoutbox.StatusDead {
			r.status, r.e.Attempts, r.lastError, r.availableAt = xoutbox.StatusPending, 0, "", now
			n++
		}
	}
	if len(ids) == 0 {
		for _, r := range s.rows {
			requeue(r)
		}
		return n, nil
	}
	for _, id := range ids {
		if r, ok := s.byID[id]; ok {
			requeue(r)
		}
	}
	return n, nil
}

// Stats returns backlog counters.
func (s *Store) Stats(_ context.Context) (xoutbox.Stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var st xoutbox.Stats
	for _, r := range s.rows {
		switch r.status {
		case xoutbox.StatusPending:
			st.Pending++
			if !r.availableAt.After(now) {
				st.OldestPending = max(st.OldestPending, now.Sub(r.availableAt))
			}
		case xoutbox.StatusProcessing:
			st.Processing++
		case xoutbox.StatusDead:
			st.Dead++
		}
	}
	return st, nil
}

// Record is a snapshot of one stored event, for assertions in tests.
type Record struct {
	Event     xoutbox.Event
	Status    xoutbox.Status
	LastError string
}

// Records returns a snapshot of every stored event in insertion order,
// optionally filtered to the given statuses.
func (s *Store) Records(statuses ...xoutbox.Status) []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Record
	for _, r := range s.rows {
		if len(statuses) == 0 || slices.Contains(statuses, r.status) {
			out = append(out, Record{Event: copyEvent(r.e), Status: r.status, LastError: r.lastError})
		}
	}
	return out
}

func copyEvent(e xoutbox.Event) xoutbox.Event {
	e.Headers = cloneHeaders(e.Headers)
	e.Payload = slices.Clone(e.Payload)
	return e
}

func cloneHeaders(h map[string]string) map[string]string {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out
}
