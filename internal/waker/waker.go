package waker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/timer"
)

// Waker is the single fleet waker. Only the elected leader dispatches; it covers
// timer scopes whose owner is dead or unreachable (owner-resident timers are
// dispatched locally by their owner).
type Waker struct {
	Election *Election
	// DeadScopes returns the timer scopes whose owner is dead/unowned. It is a
	// cold-path provider (leader only; may list owner records).
	DeadScopes func(ctx context.Context) ([]string, error)
	Open       func(ctx context.Context, scope string) (*timer.Store, error)
	Own        func(ctx context.Context, scope string) (bool, error)
	// Handoff reports whether the local runner will dispatch a scope after Own.
	Handoff func(scope string) bool
	// Admit pins one prepared scope through open, dispatch, commit and reads.
	Admit      func(context.Context, string) (func(), error)
	Commit     func(ctx context.Context, scope string, fn func() error) error
	Forget     func(ctx context.Context, scope string) error
	Dispatcher timer.Dispatcher
	Interval   time.Duration
	Batch      int
	FiredTTL   time.Duration
	// BackoffMax caps the loop delay after consecutive errors (ADR-152). The
	// base delay is Interval; 0 or <= Interval disables extra backoff.
	BackoffMax time.Duration
	Log        *slog.Logger
	Now        func() time.Time
	// RecoverNodes runs automatic dead-node recovery (ADR-066). Optional. It is
	// invoked only by the elected leader, on the same pass as timer dispatch, so
	// no second election is needed.
	RecoverNodes func(ctx context.Context) (nodes, segments, sessions int, err error)
	// Cleanup retires stale wake minute entries (ADR-267). Optional and
	// leader-only; it runs at most once per wakeCleanupInterval so discovery
	// scans stay cheap without listing the whole wake prefix every pass.
	// Each call receives a context that ends at CleanupBudget (default one
	// second) so one pass cannot hold the next dead-owner scan.
	Cleanup func(ctx context.Context) (removed int, err error)
	// CleanupBudget is the time limit for one Cleanup call. Zero uses one second.
	CleanupBudget time.Duration

	lastCleanup time.Time
}

const (
	wakeCleanupInterval = 10 * time.Minute
	wakeCleanupBudget   = time.Second
)

func (w *Waker) nowMs() int64 {
	if w.Now != nil {
		return w.Now().UnixMilli()
	}
	return time.Now().UnixMilli()
}

func (w *Waker) log() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

// Start runs the waker loop until ctx is cancelled.
func (w *Waker) Start(ctx context.Context) {
	go w.loop(ctx)
}

// backoffDelay is the next loop delay after `fails` consecutive errors:
// base·2^fails, capped at max. Exported behavior is covered by tests.
func backoffDelay(base, max time.Duration, fails int) time.Duration {
	if base <= 0 {
		base = 5 * time.Second
	}
	if fails <= 0 || max <= base {
		return base
	}
	d := base
	for i := 0; i < fails && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d
}

func (w *Waker) loop(ctx context.Context) {
	base := w.Interval
	if base <= 0 {
		base = 5 * time.Second
	}
	fails := 0
	for {
		t := time.NewTimer(backoffDelay(base, w.BackoffMax, fails))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		if _, _, err := w.Pass(ctx); err != nil {
			fails++
			w.log().Warn("waker pass failed", "err", err, "backoff_ms", backoffDelay(base, w.BackoffMax, fails).Milliseconds())
			continue
		}
		fails = 0
	}
}

// Pass runs one waker pass. It returns how many timers were dispatched and
// whether this node was the leader for the pass (a non-leader does nothing).
func (w *Waker) Pass(ctx context.Context) (dispatched int, leader bool, err error) {
	if w.Election == nil {
		return 0, false, nil
	}
	ok, err := w.Election.Acquire(ctx)
	if err != nil {
		return 0, false, err
	}
	if !ok {
		return 0, false, nil
	}
	// Leader-only automatic recovery of dead nodes (ADR-066). Runs even when the
	// timer providers are unset.
	if w.RecoverNodes != nil {
		n, seg, sess, rerr := w.RecoverNodes(ctx)
		if rerr != nil {
			w.log().Warn("waker node recovery failed", "err", rerr)
		} else if sess > 0 {
			w.log().Info("waker recovered dead nodes", "nodes", n, "segments", seg, "sessions", sess)
		}
	}
	if w.DeadScopes == nil || w.Open == nil || w.Dispatcher == nil {
		return 0, true, nil
	}
	scopes, err := w.DeadScopes(ctx)
	if err != nil {
		return 0, true, err
	}
	for _, scope := range scopes {
		if w.Own != nil {
			owned, oerr := w.Own(ctx, scope)
			if oerr != nil {
				if errors.Is(oerr, cell.ErrResourceDeleted) {
					if w.Forget != nil {
						if ferr := w.Forget(ctx, scope); ferr != nil {
							w.log().Warn("waker forget deleted scope failed", "scope", scope, "err", ferr)
						}
					}
					continue
				}
				w.log().Warn("waker ownership check failed", "scope", scope, "err", oerr)
				continue
			}
			if !owned {
				continue
			}
			if w.Handoff != nil && w.Handoff(scope) {
				continue
			}
		}
		dispatched += func() int {
			if w.Admit != nil {
				release, err := w.Admit(ctx, scope)
				if err != nil {
					w.log().Warn("timer admission failed", "scope", scope, "err", err)
					return 0
				}
				defer release()
			}
			st, err := w.Open(ctx, scope)
			if err != nil {
				if errors.Is(err, cell.ErrResourceDeleted) {
					if w.Forget != nil {
						if ferr := w.Forget(ctx, scope); ferr != nil {
							w.log().Warn("waker forget deleted scope failed", "scope", scope, "err", ferr)
						}
					}
					return 0
				}
				w.log().Warn("waker open store failed", "scope", scope, "err", err)
				return 0
			}
			var commit timer.Commit
			if w.Commit != nil {
				commit = func(cctx context.Context, fn func() error) error { return w.Commit(cctx, scope, fn) }
			}
			n, err := timer.DispatchDueWithCommit(ctx, st, w.Dispatcher, w.nowMs(), w.Batch, w.FiredTTL, w.log(), commit)
			if err != nil {
				w.log().Warn("waker dispatch pass failed", "scope", scope, "err", err)
				return 0
			}
			return n
		}()
	}
	// Stale-entry cleanup is maintenance, not dispatch: run it after due timers
	// are dispatched so a backlogged minute cannot delay real work.
	if w.Cleanup != nil && time.Since(w.lastCleanup) >= wakeCleanupInterval {
		w.lastCleanup = time.Now()
		cctx, cancel := context.WithTimeout(ctx, w.cleanupBudget())
		n, cerr := w.Cleanup(cctx)
		cancel()
		if cerr != nil && !cleanupStopped(cerr) {
			w.log().Warn("waker wake cleanup failed", "err", cerr)
		} else if n > 0 {
			w.log().Debug("waker retired stale wake entries", "removed", n)
		}
	}
	return dispatched, true, nil
}

func (w *Waker) cleanupBudget() time.Duration {
	if w.CleanupBudget > 0 {
		return w.CleanupBudget
	}
	return wakeCleanupBudget
}

func cleanupStopped(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return errors.Is(err, context.Canceled)
}
