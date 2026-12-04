package timer

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"cellhive/internal/cell"
)

// Dispatcher delivers one due timer. The production implementation calls
// user-runtime's logical service name (mesh); tests use a fake.
type Dispatcher interface {
	Dispatch(ctx context.Context, t Timer) error
}

// NoopDispatcher logs dispatches without delivering (dev/default).
type NoopDispatcher struct{ Log *slog.Logger }

func (n NoopDispatcher) Dispatch(_ context.Context, t Timer) error {
	if n.Log != nil {
		n.Log.Info("timer dispatch (noop)", "kind", string(t.Kind), "scope", t.Scope, "token", t.Token)
	}
	return nil
}

// Runner polls the timer stores of registered scopes and dispatches due timers.
// Dispatch is at-least-once: a timer is marked fired only after a successful
// dispatch, so a failure (or a crash) leaves it for a later pass.
type Runner struct {
	Registry *Registry
	Open     func(ctx context.Context, scope string) (*Store, error)
	// Own confirms this process owns the scope before opening its local SQLite.
	// It may claim an unowned scope and restore its authoritative state.
	Own func(ctx context.Context, scope string) (bool, error)
	// Admit pins one prepared scope through open, dispatch, commit and reads.
	Admit  func(context.Context, string) (func(), error)
	Commit func(ctx context.Context, scope string, fn func() error) error
	// Forget removes a terminal scope (for example a deleted resource
	// incarnation) from the persistent wake index.
	Forget     func(ctx context.Context, scope string) error
	Dispatcher Dispatcher
	Interval   time.Duration
	Batch      int
	FiredTTL   time.Duration
	Log        *slog.Logger
	Now        func() time.Time
}

func (r *Runner) nowMs() int64 {
	if r.Now != nil {
		return r.Now().UnixMilli()
	}
	return time.Now().UnixMilli()
}

func (r *Runner) batch() int {
	if r.Batch > 0 {
		return r.Batch
	}
	return 256
}

func (r *Runner) firedTTL() time.Duration {
	if r.FiredTTL > 0 {
		return r.FiredTTL
	}
	return 24 * time.Hour
}

// Start runs the timer poll loops until ctx is cancelled.
func (r *Runner) Start(ctx context.Context) {
	go r.loop(ctx)
}

const maxConcurrentCronScopes = 8

func (r *Runner) loop(ctx context.Context) {
	if r.Registry == nil || r.Open == nil || r.Dispatcher == nil {
		return
	}
	interval := r.Interval
	if interval <= 0 {
		interval = time.Second
	}
	var cron sync.WaitGroup
	cron.Go(func() { r.loopCron(ctx, interval) })
	defer cron.Wait()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.dispatchScopes(ctx, r.Registry.dueRegular(r.nowMs()))
		}
	}
}

func (r *Runner) loopCron(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	// Reserve a spot per scope before starting its ownership and dispatch path.
	cronScopes := make(map[string]struct{}, maxConcurrentCronScopes)
	finished := make(chan string, maxConcurrentCronScopes)
	var cron sync.WaitGroup
	defer cron.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case scope := <-finished:
			delete(cronScopes, scope)
		case <-t.C:
			if len(cronScopes) == maxConcurrentCronScopes {
				continue
			}
			for _, scope := range r.Registry.dueCron(r.nowMs()) {
				if ctx.Err() != nil || len(cronScopes) == maxConcurrentCronScopes {
					break
				}
				if _, running := cronScopes[scope]; running {
					continue
				}
				cronScopes[scope] = struct{}{}
				cron.Go(func() {
					r.dispatchScope(ctx, scope)
					finished <- scope
				})
			}
		}
	}
}

func (r *Runner) log() *slog.Logger {
	if r.Log != nil {
		return r.Log
	}
	return slog.Default()
}

// Pass runs one dispatch pass over all registered scopes and returns how many
// timers were dispatched.
func (r *Runner) Pass(ctx context.Context) (int, error) {
	if r.Registry == nil || r.Open == nil || r.Dispatcher == nil {
		return 0, nil
	}
	return r.dispatchScopes(ctx, r.Registry.Due(r.nowMs())), nil
}

func (r *Runner) dispatchScopes(ctx context.Context, scopes []string) int {
	dispatched := 0
	for _, scope := range scopes {
		if ctx.Err() != nil {
			break
		}
		dispatched += r.dispatchScope(ctx, scope)
	}
	return dispatched
}

func (r *Runner) dispatchScope(ctx context.Context, scope string) int {
	_, gen, present := r.Registry.snapshot(scope)
	if !present {
		return 0
	}
	if r.Own != nil {
		owned, err := r.Own(ctx, scope)
		if err != nil {
			if errors.Is(err, cell.ErrResourceDeleted) {
				r.Registry.removeIf(scope, gen)
				if r.Forget != nil {
					if ferr := r.Forget(ctx, scope); ferr != nil {
						r.log().Warn("timer forget deleted scope failed", "scope", scope, "err", ferr)
					}
				}
				return 0
			}
			r.log().Warn("timer ownership check failed", "scope", scope, "err", err)
			return 0
		}
		if !owned {
			r.Registry.removeIf(scope, gen)
			return 0
		}
	}
	if r.Admit != nil {
		release, err := r.Admit(ctx, scope)
		if err != nil {
			r.log().Warn("timer admission failed", "scope", scope, "err", err)
			return 0
		}
		defer release()
	}
	st, err := r.Open(ctx, scope)
	if err != nil {
		if errors.Is(err, cell.ErrResourceDeleted) {
			// The resource incarnation is intentionally gone. Stop local
			// polling and remove its wake-index pointer so every node does
			// not keep rediscovering the same orphan.
			r.Registry.removeIf(scope, gen)
			if r.Forget != nil {
				if ferr := r.Forget(ctx, scope); ferr != nil {
					r.log().Warn("timer forget deleted scope failed", "scope", scope, "err", ferr)
				}
			}
			return 0
		}
		r.log().Warn("timer open store failed", "scope", scope, "err", err)
		return 0
	}
	var commit Commit
	if r.Commit != nil {
		commit = func(cctx context.Context, fn func() error) error { return r.Commit(cctx, scope, fn) }
	}
	n, err := DispatchDueWithCommit(ctx, st, r.Dispatcher, r.nowMs(), r.batch(), r.firedTTL(), r.log(), commit)
	if err != nil {
		r.log().Warn("timer dispatch pass failed", "scope", scope, "err", err)
		return 0
	}
	// Re-arm precisely, or forget the scope when it has no pending timer, so
	// the runner neither scans it every pass nor pins its cell resident.
	if next, nerr := st.NextDue(ctx); nerr == nil {
		if next == 0 {
			r.Registry.removeIf(scope, gen)
		} else {
			r.Registry.setIfUnchanged(scope, gen, next)
		}
	}
	return n
}
