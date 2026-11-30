package timer

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"cellhive/internal/cellstore"
	"cellhive/internal/scheduleoutbox"
)

// Store persists timers in the owning cell's SQLite. Due records and the fired
// TTL table live in one cell database, so the timer set is copied, recovered,
// and fenced exactly like any other cell state.
type Store struct {
	cell *cellstore.Cell
	// Index, when set, keeps the bucket wake index in sync (ADR-099).
	Index Index
	// Now is an optional dispatch clock for deterministic tests.
	Now func() time.Time
	// CronNext returns the next regular occurrence across this worker, strictly after afterMs.
	CronNext func(context.Context, string, int64) (int64, error)
}

const schema = `
CREATE TABLE IF NOT EXISTS _cf_timers (
  token      TEXT PRIMARY KEY,
  due_ms     INTEGER NOT NULL,
  kind       TEXT NOT NULL,
  scope      TEXT NOT NULL,
  occurrence TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS _cf_timers_due ON _cf_timers(due_ms);
CREATE INDEX IF NOT EXISTS _cf_timers_kind_occurrence ON _cf_timers(kind, occurrence);
CREATE INDEX IF NOT EXISTS _cf_timers_due_token ON _cf_timers(due_ms, token);
CREATE TABLE IF NOT EXISTS _cf_timer_retry (
  token          TEXT PRIMARY KEY,
  attempt        INTEGER NOT NULL,
  retry_after_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS _cf_fired (
  token      TEXT PRIMARY KEY,
  expires_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS _cf_fired_expires ON _cf_fired(expires_ms);
`

// InsertTx allows a producer sharing the timer cell to commit its state and
// dispatch outbox atomically. The producer must publish the wake index before
// committing, and register the scope after commit (as Store.Upsert does).
func InsertTx(ctx context.Context, tx *sql.Tx, t Timer) error {
	if !t.Kind.Valid() || t.Token == "" {
		return fmt.Errorf("timer: invalid transactional timer")
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO _cf_timers(token,due_ms,kind,scope,occurrence) SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM _cf_fired WHERE token=?) ON CONFLICT(token) DO UPDATE SET due_ms=excluded.due_ms,kind=excluded.kind,scope=excluded.scope,occurrence=excluded.occurrence WHERE NOT EXISTS (SELECT 1 FROM _cf_timer_retry WHERE token=excluded.token)`, t.Token, t.DueAtMs, string(t.Kind), t.Scope, t.Occurrence, t.Token)
	return err
}

// Index mirrors a scope's earliest pending timer into the bucket wake index so
// the fleet waker can find due work without listing every cell (ADR-099).
type Index interface {
	Put(ctx context.Context, scope string, dueMs int64, kind, token string) error
	Delete(ctx context.Context, scope string) error
}

// NewStore opens (migrating if needed) the timer tables in a cell.
func NewStore(ctx context.Context, c *cellstore.Cell) (*Store, error) {
	// Timer stores are opened on every due poll. Re-running the idempotent DDL
	// inside Cell.Tx would still advance its capture txid on every read.
	var objects int
	err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE name IN ('_cf_timers','_cf_timers_due','_cf_timers_kind_occurrence','_cf_timers_due_token','_cf_timer_retry','_cf_fired','_cf_fired_expires')`).Scan(&objects)
	if err != nil {
		return nil, fmt.Errorf("timer: check schema: %w", err)
	}
	outboxCurrent, err := scheduleoutbox.Current(ctx, c.DB, scheduleoutbox.Timer)
	if err != nil {
		return nil, fmt.Errorf("timer: check outbox: %w", err)
	}
	if objects != 7 || !outboxCurrent {
		if _, err := c.Tx(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, schema); err != nil {
				return err
			}
			return scheduleoutbox.Install(ctx, tx, scheduleoutbox.Timer)
		}); err != nil {
			return nil, fmt.Errorf("timer: migrate: %w", err)
		}
	}
	return &Store{cell: c}, nil
}

// NextDue returns the earliest pending timer's due time, or 0 when none.
func (s *Store) NextDue(ctx context.Context) (int64, error) {
	var next sql.NullInt64
	if err := s.cell.DB.QueryRowContext(ctx, `SELECT MIN(CASE WHEN r.retry_after_ms > t.due_ms THEN r.retry_after_ms ELSE t.due_ms END)
		FROM _cf_timers t LEFT JOIN _cf_timer_retry r ON r.token=t.token`).Scan(&next); err != nil {
		return 0, err
	}
	if !next.Valid {
		return 0, nil
	}
	return next.Int64, nil
}

// KVExpiryDue returns the sole durable KV expiry timer. A duplicate is treated
// as missing so its caller rebuilds the single-timer invariant instead of
// trusting one of several potentially stale wakeups.
func (s *Store) KVExpiryDue(ctx context.Context) (int64, bool, error) {
	var due sql.NullInt64
	var count int
	err := s.cell.DB.QueryRowContext(ctx, `SELECT MIN(due_ms), COUNT(*) FROM _cf_timers WHERE kind=? AND occurrence=?`,
		string(KindKVExpire), string(KindKVExpire)).Scan(&due, &count)
	if err != nil {
		return 0, false, err
	}
	return due.Int64, count == 1, nil
}

// syncIndex mirrors the scope's earliest due into the wake index.
func (s *Store) syncIndex(ctx context.Context) error {
	if s.Index == nil {
		return nil
	}
	scope := s.cell.Scope.String()
	next, err := s.NextDue(ctx)
	if err != nil {
		return err
	}
	if next == 0 {
		return s.Index.Delete(ctx, scope)
	}
	return s.Index.Put(ctx, scope, next, "", "")
}

// SyncIndex republishes this scope's earliest due from the authoritative timer
// rows (ADR-177). Call it whenever a node (re)claims or opens a timer scope, so
// an index entry lost to a crash or a bucket failure is rebuilt.
func (s *Store) SyncIndex(ctx context.Context) error { return s.syncIndex(ctx) }

// Upsert inserts or updates a timer row, keyed by token.
func (s *Store) Upsert(ctx context.Context, t Timer) error {
	if !t.Kind.Valid() {
		return fmt.Errorf("timer: invalid kind %q", t.Kind)
	}
	if t.Token == "" {
		return fmt.Errorf("timer: empty token")
	}
	// Publish the wake index BEFORE the row commits (ADR-177). The index may
	// then only be ahead of the timers (a false positive the waker clears),
	// never behind them (a wake nobody discovers). The entry carries the earlier
	// of this timer and any already-pending one, so it cannot hide an earlier
	// timer either.
	if s.Index != nil {
		due := t.DueAtMs
		if cur, err := s.NextDue(ctx); err != nil {
			return fmt.Errorf("timer: read earliest due: %w", err)
		} else if cur > 0 && cur < due {
			due = cur
		}
		if err := s.Index.Put(ctx, s.cell.Scope.String(), due, string(t.Kind), t.Token); err != nil {
			return fmt.Errorf("timer: publish wake index: %w", err)
		}
	}
	// Every cell write goes through Cell.Tx so it advances the cell's txid and
	// the capture watermark covers it before the caller is acknowledged (RPO=0).
	_, err := s.cell.Tx(ctx, func(tx *sql.Tx) error {
		return InsertTx(ctx, tx, t)
	})
	// Correct the entry from the committed timer set, and also on failure (a
	// pre-published entry may name a timer that never committed, and a concurrent
	// earlier timer may have committed after our pre-read). Index.Delete(0) on an
	// empty set prevents a phantom entry from surviving a failed transaction.
	_ = s.syncIndex(ctx)
	return err
}

// RemoveByOccurrence deletes the timer row for an occurrence (used to replace a
// DO object's single alarm, ADR-079).
func (s *Store) RemoveByOccurrence(ctx context.Context, occurrence string) error {
	_, err := s.cell.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM _cf_timer_retry WHERE token IN (SELECT token FROM _cf_timers WHERE occurrence=?)`, occurrence); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM _cf_timers WHERE occurrence=?`, occurrence)
		return err
	})
	if err == nil {
		_ = s.syncIndex(ctx)
	}
	return err
}

// Due returns timers due at or before nowMs, ascending by due time, excluding
// tokens already fired within their TTL. limit <= 0 means no limit.
func (s *Store) Due(ctx context.Context, nowMs int64, limit int) ([]Timer, error) {
	q := `SELECT t.token, t.due_ms, t.kind, t.scope, t.occurrence, r.token IS NOT NULL FROM _cf_timers t
	      LEFT JOIN _cf_timer_retry r ON r.token=t.token
	      WHERE t.due_ms <= ? AND COALESCE(r.retry_after_ms, 0) <= ?
	        AND t.token NOT IN (SELECT token FROM _cf_fired WHERE expires_ms > ?)
	      ORDER BY t.due_ms ASC, t.token ASC`
	args := []any{nowMs, nowMs, nowMs}
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}
	rows, err := s.cell.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Timer
	for rows.Next() {
		var t Timer
		var kind string
		if err := rows.Scan(&t.Token, &t.DueAtMs, &kind, &t.Scope, &t.Occurrence, &t.retrying); err != nil {
			return nil, err
		}
		t.Kind = Kind(kind)
		out = append(out, t)
	}
	return out, rows.Err()
}

// MarkFired records a token as fired until expiresMs and removes its timer row in
// one transaction, so a successful dispatch is not re-delivered within the TTL.
func (s *Store) MarkFired(ctx context.Context, token string, expiresMs int64) error {
	_, err := s.cell.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO _cf_fired(token, expires_ms) VALUES(?,?)
			ON CONFLICT(token) DO UPDATE SET expires_ms=excluded.expires_ms`, token, expiresMs); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM _cf_timers WHERE token = ?`, token); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM _cf_timer_retry WHERE token = ?`, token); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	_ = s.syncIndex(ctx)
	return nil
}

// IsFired reports whether a token was fired and its TTL has not expired.
func (s *Store) IsFired(ctx context.Context, token string, nowMs int64) (bool, error) {
	var n int
	if err := s.cell.DB.QueryRowContext(ctx,
		`SELECT count(1) FROM _cf_fired WHERE token = ? AND expires_ms > ?`, token, nowMs).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

// Prune deletes expired fired rows and returns how many were removed.
func (s *Store) Prune(ctx context.Context, nowMs int64) (int, error) {
	var n int64
	if _, err := s.cell.Tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM _cf_fired WHERE expires_ms <= ?`, nowMs)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return nil
	}); err != nil {
		return 0, err
	}
	return int(n), nil
}

// HasExpiredFired avoids opening a write transaction (and a durability proof)
// on every timer poll when there is nothing to prune.
func (s *Store) HasExpiredFired(ctx context.Context, nowMs int64) (bool, error) {
	var found int
	err := s.cell.DB.QueryRowContext(ctx, `SELECT 1 FROM _cf_fired WHERE expires_ms <= ? LIMIT 1`, nowMs).Scan(&found)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// Count returns the number of live (unfired) timer rows.
func (s *Store) Count(ctx context.Context) (int, error) {
	var n int
	err := s.cell.DB.QueryRowContext(ctx, `SELECT count(1) FROM _cf_timers`).Scan(&n)
	return n, err
}
