// Package cellstore provides per-cell SQLite storage.
//
// Each cell owns exactly one SQLite database file under
// <DataDir>/cells/<ns>/<class>/<id>.db. The store enforces WAL journaling so
// that an external supervisor can observe the WAL (see internal/wal).
package cellstore

import (
	"container/list"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/pagedvfs"
	"cellhive/internal/telemetry"
	sqlite3 "github.com/mattn/go-sqlite3"
	"go.opentelemetry.io/otel/attribute"
)

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("cellstore: not found")

// ErrNamespaceDeleting is a temporary local admission rejection, not a
// distributed resource tombstone. Callers must still enforce control fences.
var ErrNamespaceDeleting = errors.New("cellstore: namespace deletion in progress")

type interactiveHydrationKey struct{}

// WithInteractiveHydration marks request-driven cold work independently of
// deadlines: an incoming HTTP context normally has no deadline at all.
func WithInteractiveHydration(ctx context.Context) context.Context {
	return context.WithValue(ctx, interactiveHydrationKey{}, true)
}

// Store opens cells under a data directory.
type Store struct {
	// Maintenance is startup-only: opens existing cells without bootstrap and
	// permits legacy metadata solely for the offline migration coordinator.
	Maintenance bool
	DataDir     string

	// Hydrate, when set, is called once before a cell is opened for the first
	// time on this host if its SQLite file does not yet exist. It should
	// populate dest with the cell's durable state (e.g. by restoring the bucket
	// replica), which is how a fresh owner recovers cells after a crash or
	// takeover. A nil hook leaves new cells empty.
	Hydrate func(ctx context.Context, sc cell.Scope, dest string) error

	// LocalDurable checks an existing non-paged database before cold activation.
	// It must only query durable metadata, never reenter Cell or capture.Ensure.
	// A nil hook preserves standalone Store behavior.
	LocalDurable func(ctx context.Context, sc cell.Scope) (uint64, error)

	// RecoverVerified is an opt-in full-image activation path for host cells.
	// It runs inside the opening gate BEFORE SQLite is opened and must recover
	// accepted spool/follower evidence, verify the existing fenced LTX chain,
	// then publish the image. It must not reenter Store for this scope. Native DO
	// and sparse paged activation are not routed through this callback.
	RecoverVerified func(context.Context, cell.Scope, string) (cell.LTXPosition, error)
	NativeSchema    bool // create/require format 2; never upgrade an existing file in place

	// Paged, when set, takes precedence over Hydrate for a cold cell: it returns
	// a page source for the cell's pinned replication cut, in which case the
	// local file is created sparse and SQLite faults pages from the source on
	// first use (ADR-160). Returning ok=false falls back to Hydrate (small
	// chains, or no compacted L1 page index yet).
	Paged func(ctx context.Context, sc cell.Scope, dest string) (pagedvfs.Source, bool, error)

	// PagedHydrateMBPS is the background fill rate for a paged cell (0 =
	// disabled, keep it sparse and fault every cold page). One hydrator runs per
	// node at a time.
	PagedHydrateMBPS int

	// Eviction is disabled on a zero-valued Store; cell-agent config defaults
	// to 32 handles / 5m idle. MaxOpenCells is a periodic soft cap on the
	// number of cached cells; IdleTTL closes a cell after that long without use.
	// Drop, when set, runs before a cell is closed so the owner can stop the
	// cell's capture loop first. Eviction releases only the local handle: the
	// cell's ownership record is untouched, and the next request reopens it.
	MaxOpenCells int
	IdleTTL      time.Duration
	// HydrateParallel bounds concurrent cold hydrates across scopes. Per-scope
	// opens are parallel, but a mass restart must not hydrate every cell at once
	// (parallel RestoreChain fetches can exceed the container memory limit).
	HydrateParallel int
	// HydrateInteractiveParallel bounds explicitly marked request hydrates or
	// callers with their own deadline. Background cron/queue/waker uses the
	// separate HydrateParallel pool, so a stuck background restore cannot starve
	// invocation/KV requests.
	HydrateInteractiveParallel int
	// HydrateTimeout bounds a single cold hydrate. Background callers (queue,
	// cron, waker, timers) pass contexts with no deadline; without this one slow
	// COS GET held the hydrate slot forever and every other cold cell stalled.
	HydrateTimeout time.Duration
	Drop           func(ctx context.Context, sc cell.Scope) error
	// Pin, when set, excludes a scope from LRU/idle eviction. The control cell
	// is pinned: it is the hottest cell, and reopening it re-runs schema
	// migration and forces capture to rebuild its baseline (ADR-272).
	Pin func(sc cell.Scope) bool
	// BeforeEvict runs after capture stops and before the local handle is
	// closed. idle is true only for IdleTTL eviction, not an over-capacity
	// LRU eviction. It must not block; cell-agent uses it to enqueue an
	// optional L9 snapshot while ownership is still valid.
	BeforeEvict func(ctx context.Context, sc cell.Scope, idle bool)
	// EvictionReady may defer eviction for durable maintenance still pending.
	// Called outside the store mutex, with the scope eviction gate held, before
	// capture is stopped. It must not reenter Store or perform remote I/O.
	EvictionReady func(context.Context, *Cell) bool
	// OnEvicted runs after an LRU/idle eviction removed the local handle. It
	// must not reopen the cell; cell-agent uses it to drop local bookkeeping
	// (owned set, resume hints) while leaving the bucket owner record intact.
	OnEvicted func(sc cell.Scope)
	// OnForget runs after an explicit Forget/TryForget removed local files.
	OnForget func(sc cell.Scope)

	openMu                  sync.Mutex // serializes hydrate-slot initialization
	hydrateSem              chan struct{}
	hydrateInteractiveSem   chan struct{}
	resourceGenerationLocks [64]sync.Mutex

	evicted atomic.Uint64
	sweeps  atomic.Uint64

	mu     sync.Mutex
	cond   *sync.Cond
	cells  map[string]*Cell
	lru    *list.List // front = most recently used; values are *lruEnt
	byPath map[string]*list.Element
	busy   map[string]int // in-flight requests per gate key (a cell scope)
	// opening marks a cold open/hydrate in progress. It is per-scope, so a slow
	// bucket restore of one cell does not block every other cell open (which
	// made rolling restarts look like a total KV outage).
	opening map[string]bool
	// evicting gates a key whose cell is being closed/deleted. It is set and
	// cleared under s.mu; Cell/BeginRequest wait on this per-scope gate. Keep
	// it scoped: a global eviction lock would let one slow close block opens of
	// unrelated cells.
	evicting map[string]bool
	retiring map[string]resourceRetirement
	deleting map[string]bool // local namespace gate, protected by mu

	// diskMu caches the cold-path DiskFiles walk for metrics (ADR-122).
	diskMu    sync.Mutex
	diskFiles int
	diskBytes int64
	diskAt    time.Time
}

type lruEnt struct {
	path string
	last time.Time
}

// New creates a Store rooted at dataDir.
func New(dataDir string) (*Store, error) {
	return newStore(dataDir, 0)
}

func newStore(dataDir string, hydrateParallel int) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		DataDir:         dataDir,
		HydrateParallel: hydrateParallel,
		cells:           map[string]*Cell{},
		lru:             list.New(),
		byPath:          map[string]*list.Element{},
		busy:            map[string]int{},
		evicting:        map[string]bool{},
	}
	s.cond = sync.NewCond(&s.mu)
	return s, nil
}

// waitLocked waits for a store predicate while respecting cancellation. The
// caller holds s.mu. Cancellation only wakes waiters; it cannot cancel another
// request's open/eviction or change its gate.
func (s *Store) waitLocked(ctx context.Context, blocked func() bool) error {
	if !blocked() {
		return ctx.Err()
	}
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.cond.Broadcast()
		s.mu.Unlock()
	})
	defer stop()
	for blocked() {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.cond.Wait()
	}
	return ctx.Err()
}

// BeginRequest is the compatibility gate for callers without a context.
// Request paths must use BeginRequestContext so an eviction cannot hold an
// already cancelled request indefinitely.
// Deprecated: retirement-aware callers must use BeginRequestContext and handle
// rejection; this compatibility wrapper returns nil when admission is rejected.
func (s *Store) BeginRequest(key string) func() {
	end, _ := s.BeginRequestContext(context.Background(), key)
	return end
}

// BeginRequestContext pins a gate key until end is called. Cancellation while
// waiting does not admit a request and does not alter the active eviction.
func (s *Store) BeginRequestContext(ctx context.Context, key string) (func(), error) {
	if key == "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return func() {}, nil
	}
	s.mu.Lock()
	ns, _, _ := strings.Cut(key, "/")
	if s.deleting[ns] {
		s.mu.Unlock()
		return nil, ErrNamespaceDeleting
	}
	if _, retired := s.retiring[key]; retired {
		s.mu.Unlock()
		return nil, cell.ErrResourceDeleted
	}
	if err := s.waitLocked(ctx, func() bool {
		_, retired := s.retiring[key]
		return s.evicting[key] && !retired && !s.deleting[ns]
	}); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if s.deleting[ns] {
		s.mu.Unlock()
		return nil, ErrNamespaceDeleting
	}
	if _, retired := s.retiring[key]; retired {
		s.mu.Unlock()
		return nil, cell.ErrResourceDeleted
	}
	s.busy[key]++
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			if s.busy[key] > 0 {
				s.busy[key]--
			}
			if s.busy[key] == 0 {
				delete(s.busy, key)
				s.cond.Broadcast()
			}
			s.mu.Unlock()
		})
	}, nil
}

func (s *Store) touchLocked(p string) {
	if e, ok := s.byPath[p]; ok {
		e.Value.(*lruEnt).last = time.Now()
		s.lru.MoveToFront(e)
	}
}

func (s *Store) hydrateSlot(ctx context.Context, interactive bool) (func(), error) {
	n := s.HydrateParallel
	if n <= 0 {
		n = 2
	}
	if interactive {
		n = s.HydrateInteractiveParallel
		if n <= 0 {
			n = 2
		}
	}
	s.openMu.Lock()
	if interactive {
		if s.hydrateInteractiveSem == nil || cap(s.hydrateInteractiveSem) != n {
			s.hydrateInteractiveSem = make(chan struct{}, n)
		}
	} else if s.hydrateSem == nil || cap(s.hydrateSem) != n {
		s.hydrateSem = make(chan struct{}, n)
	}
	sem := s.hydrateSem
	if interactive {
		sem = s.hydrateInteractiveSem
	}
	s.openMu.Unlock()
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Store) hydrateContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.HydrateTimeout <= 0 {
		return ctx, func() {}
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.HydrateTimeout)
}

// Cell returns a shared, cached Cell for the scope, opening and migrating it
// only once. The returned Cell must NOT be closed by the caller; it is released
// by Store.Close or by an eviction sweep.
func (s *Store) Cell(ctx context.Context, sc cell.Scope) (*Cell, error) {
	if err := sc.Validate(); err != nil {
		return nil, err
	}
	p := filepath.Join(s.DataDir, "cells", sc.Namespace, sc.Class, sc.ID+".db")
	key := sc.String()
	// Classify the caller before hydrateContext adds its internal timeout.
	_, interactive := ctx.Deadline()
	interactive = interactive || ctx.Value(interactiveHydrationKey{}) == true
	s.mu.Lock()
	waitCtx := ctx
	endWait := func() {}
	if s.evicting[key] || s.opening[key] {
		tracedCtx, waitSpan := telemetry.Tracer().Start(ctx, "cell.wait_existing_open")
		waitSpan.SetAttributes(attribute.String("cell.scope", key), attribute.Bool("cell.opening", s.opening[key]), attribute.Bool("cell.evicting", s.evicting[key]))
		waitCtx = tracedCtx
		endWait = func() { waitSpan.End() }
	}
	waitErr := s.waitLocked(waitCtx, func() bool {
		return !s.deleting[sc.Namespace] && (s.evicting[key] || s.opening[key])
	})
	endWait()
	if waitErr != nil {
		s.mu.Unlock()
		return nil, waitErr
	}
	if s.deleting[sc.Namespace] {
		s.mu.Unlock()
		return nil, ErrNamespaceDeleting
	}

	var exhausted *Cell
	if c, ok := s.cells[p]; ok && !c.Closed() && !c.captureEnded.Load() {
		s.touchLocked(p)
		s.mu.Unlock()
		return c, nil
	} else if ok {
		exhausted = c
		delete(s.cells, p)
		if e := s.byPath[p]; e != nil {
			s.lru.Remove(e)
			delete(s.byPath, p)
		}
	}
	if s.opening == nil {
		s.opening = make(map[string]bool)
	}
	s.opening[key] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.opening, key)
		s.cond.Broadcast()
		s.mu.Unlock()
	}()
	// Close the exhausted handle under this scope's opening gate, before recovery replaces its files.
	if exhausted != nil {
		if err := exhausted.Close(); err != nil {
			return nil, err
		}
	}
	// Directory creation is part of opening, so namespace deletion must drain it.
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}

	ctx, openSpan := telemetry.Tracer().Start(ctx, "cell.open_uncached")
	defer openSpan.End()
	openSpan.SetAttributes(attribute.String("cell.scope", sc.String()))
	_, statErr := os.Stat(p)
	missing := errors.Is(statErr, os.ErrNotExist)
	markerPS, markerCommit, markerTx, markerClean, markerExists, markerValid, markerErr := readPagedMarker(p)
	if markerErr != nil {
		return nil, markerErr
	}
	if markerExists && !markerValid {
		return nil, fmt.Errorf("%w: invalid paged marker %s", ErrPagedCacheUnusable, p)
	}
	if missing && markerExists {
		// A marker without its file is leftover state: drop it.
		removePagedMarker(p)
		markerExists = false
		markerValid = false
	}
	// A dirty marker means the previous process died with this paged cache
	// open. Its last durable txid is unknown, so rebuilding from the bucket
	// could silently drop locally acked pages. Fail closed before probing the
	// bucket: a transient probe error or a config change must not turn into a
	// cache discard.
	if markerExists && markerValid && !markerClean {
		return nil, fmt.Errorf("%w: dirty paged cache %s (crash before clean close)", ErrPagedCacheUnusable, p)
	}
	var recoveredPosition cell.LTXPosition
	recovered := s.RecoverVerified != nil && sc.IsReservedClass()
	if recovered {
		if markerExists || s.Paged != nil || pagedvfs.IsPaged(p) {
			return nil, fmt.Errorf("%w: verified full-image recovery cannot reuse a paged cache", ErrPagedCacheUnusable)
		}
		if !missing && s.NativeSchema {
			if err := RequireNativeImage(ctx, p); err != nil {
				// A damaged cache can still be rebuilt from verified replication.
				// A recognizable old database must stay available for conversion.
				var sqliteErr sqlite3.Error
				if !errors.As(err, &sqliteErr) || (sqliteErr.Code != sqlite3.ErrNotADB && sqliteErr.Code != sqlite3.ErrCorrupt) {
					return nil, err
				}
			}
		}
		hctx, cancel := s.hydrateContext(ctx)
		release, err := s.hydrateSlot(hctx, interactive)
		if err != nil {
			cancel()
			return nil, err
		}
		recoveredPosition, err = s.RecoverVerified(hctx, sc, p)
		release()
		cancel()
		var emptyBootstrap bool
		if !missing && s.NativeSchema && sc.Class == "__kv__" && errors.Is(err, ErrLocalWithoutChain) {
			err = checkEmptyNativeKV(ctx, p)
			emptyBootstrap = err == nil
		}
		if err != nil {
			return nil, fmt.Errorf("cellstore: verified recovery %s: %w", sc, err)
		}
		_, statErr = os.Stat(p)
		missing = errors.Is(statErr, os.ErrNotExist)
		if statErr != nil && !missing {
			return nil, statErr
		}
		if (missing || emptyBootstrap) != (recoveredPosition.TXID == 0) || (recoveredPosition.TXID != 0 && recoveredPosition.Epoch == 0) {
			return nil, errors.New("cellstore: verified recovery image/position mismatch")
		}
	}
	// A sparse paged cache is not a database: it must be served by the paged VFS,
	// never by the base VFS. Treat it like a cold cell and re-register it.
	cold := missing || markerExists
	if !recovered && !cold && !pagedvfs.IsPaged(p) && s.LocalDurable != nil {
		if err := s.validateLocal(ctx, sc, p, interactive); err != nil {
			return nil, err
		}
	}
	paged := false
	freshSparse := false
	var restoredTXID uint64
	if cold && (missing || markerValid) && s.Paged != nil {
		hctx, cancel := s.hydrateContext(ctx)
		slotCtx, slotSpan := telemetry.Tracer().Start(hctx, "cell.restore_slot_wait")
		release, rerr := s.hydrateSlot(slotCtx, interactive)
		slotSpan.End()
		if rerr != nil {
			cancel()
			return nil, fmt.Errorf("cellstore: paged %s: %w", sc, rerr)
		}
		src, ok, perr := s.Paged(hctx, sc, p)
		release()
		cancel()
		if perr != nil {
			return nil, fmt.Errorf("cellstore: paged %s: %w", sc, perr)
		}
		if ok {
			srcTx := uint64(0)
			if ts, ok := src.(interface{ TxID() uint64 }); ok {
				srcTx = ts.TxID()
			}
			if markerTx > 0 && srcTx > 0 && srcTx < markerTx {
				// The bucket cut is older than the local cache marker. Reusing or
				// truncating here would roll back locally acked pages; leave the
				// file in place for an operator/retry rather than lose data.
				return nil, fmt.Errorf("%w: bucket cut txid %d older than local marker %d",
					ErrPagedCacheUnusable, srcTx, markerTx)
			}
			reuse := markerExists && !missing && markerPS == src.PageSize() && markerCommit == src.Commit()
			if reuse && markerTx > 0 && srcTx > 0 && markerTx != srcTx {
				// The cut advanced since the cache was created. Re-registering the
				// old hydration set would fault old pages; rebuild from the newer
				// cut instead.
				reuse = false
			}
			// Write the marker before the file can become sparse, so a crash in
			// between cannot leave a sparse file that looks complete.
			if err := writePagedMarker(p, src.PageSize(), src.Commit(), srcTx, false); err != nil {
				return nil, fmt.Errorf("cellstore: paged marker %s: %w", sc, err)
			}
			if reuse {
				if err := pagedvfs.Register(p, src); err != nil {
					// Never leave a sparse file without its marker: a later open
					// could mistake it for a complete database. Drop the whole
					// file set; if cleanup fails, surface it so the caller does
					// not treat the cache as usable.
					if rerr := removeCellFileSet(p); rerr != nil {
						return nil, fmt.Errorf("cellstore: paged register %s: %v (cleanup: %w)", sc, err, rerr)
					}
					return nil, fmt.Errorf("cellstore: paged register %s: %w", sc, err)
				}
			} else if err := pagedvfs.Prepare(p, src); err != nil {
				if rerr := removeCellFileSet(p); rerr != nil {
					return nil, fmt.Errorf("cellstore: paged prepare %s: %v (cleanup: %w)", sc, err, rerr)
				}
				return nil, fmt.Errorf("cellstore: paged prepare %s: %w", sc, err)
			} else {
				// This process just created the sparse file. It has no locally
				// acked pages yet, so a failed SQLite open must not leave the
				// dirty marker that fail-closes every later open.
				freshSparse = true
			}
			paged = true
			restoredTXID = srcTx
			missing = false // the sparse file now exists
		}
	}
	if cold && markerExists && !paged {
		// Without a source we cannot prove its cut covers the local cache.
		return nil, fmt.Errorf("%w: paged source unavailable for existing cache %s", ErrPagedCacheUnusable, p)
	}
	if !recovered && missing && s.Hydrate != nil {
		hctx, cancel := s.hydrateContext(ctx)
		slotCtx, slotSpan := telemetry.Tracer().Start(hctx, "cell.restore_slot_wait")
		release, rerr := s.hydrateSlot(slotCtx, interactive)
		slotSpan.End()
		if rerr != nil {
			cancel()
			return nil, fmt.Errorf("cellstore: hydrate %s: %w", sc, rerr)
		}
		err := s.Hydrate(hctx, sc, p)
		release()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("cellstore: hydrate %s: %w", sc, err)
		}
	}
	if !paged && missing && s.Hydrate == nil {
		if _, _, _, _, exists, _, err := readPagedMarker(p); err != nil {
			return nil, err
		} else if exists {
			return nil, fmt.Errorf("%w: %s", ErrPagedCacheUnusable, p)
		}
	}
	sqliteCtx, sqliteSpan := telemetry.Tracer().Start(ctx, "cell.open_sqlite")
	c, err := openCellModeFormat(sqliteCtx, sc, p, paged, s.Maintenance, s.NativeSchema && sc.IsReservedClass())
	if err != nil {
		sqliteSpan.RecordError(err)
	}
	sqliteSpan.End()
	if err != nil {
		if paged {
			pagedvfs.Release(p)
		}
		if freshSparse {
			if rerr := removeCellFileSet(p); rerr != nil {
				return nil, fmt.Errorf("cellstore: paged open %s: %v (cleanup: %w)", sc, err, rerr)
			}
		}
		return nil, err
	}
	if restoredTXID > 0 {
		if err := c.AdoptRestoreTXID(ctx, restoredTXID); err != nil {
			_ = c.Close()
			if freshSparse {
				pagedvfs.Release(p)
				if rerr := removeCellFileSet(p); rerr != nil {
					return nil, fmt.Errorf("cellstore: paged open %s: %v (cleanup: %w)", sc, err, rerr)
				}
			}
			return nil, err
		}
	}
	c.recoveredPosition = recoveredPosition
	if c.nativeFormat && recoveredPosition.TXID != 0 {
		if err := c.EnableCommitObservation(ctx); err != nil {
			_ = c.Close()
			return nil, err
		}
		// The observer cannot account for frames predating its installation.
		info, err := os.Stat(c.WALPath())
		c.pristineRecovery = errors.Is(err, os.ErrNotExist) || (err == nil && info.Size() == 0)
	}
	if paged {
		c.paged = true
		c.hydrateStop = pagedvfs.HydrateRate(p, s.PagedHydrateMBPS, func(complete bool) {
			if complete {
				removePagedMarker(p)
			}
		})
	}
	s.mu.Lock()
	s.cells[p] = c
	s.byPath[p] = s.lru.PushFront(&lruEnt{path: p, last: time.Now()})
	s.mu.Unlock()
	return c, nil
}

// Start runs the eviction sweeper until ctx is cancelled. It is a no-op when
// eviction is disabled.
func (s *Store) Start(ctx context.Context) {
	if s.IdleTTL <= 0 && s.MaxOpenCells <= 0 {
		return
	}
	interval := 30 * time.Second
	if s.IdleTTL > 0 {
		// Keep the cap sweep responsive even with a long idle TTL; use the
		// shorter of 30s and half the TTL for idle expiry.
		if d := s.IdleTTL / 2; d < interval {
			interval = d
		}
	}
	if interval < time.Second {
		interval = time.Second
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				s.Sweep(ctx)
			}
		}
	}()
}

// Sweep evicts idle cells and cells over MaxOpenCells, least-recently-used
// first. It skips a cell whose namespace has an in-flight request and returns
// the number evicted.
func (s *Store) Sweep(ctx context.Context) int {
	s.sweeps.Add(1)
	evicted := 0
	for {
		if !s.shouldEvict() {
			return evicted
		}
		if !s.evictOne(ctx) {
			return evicted
		}
		evicted++
	}
}

func (s *Store) shouldEvict() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.MaxOpenCells > 0 && len(s.cells) > s.MaxOpenCells {
		return true
	}
	if s.IdleTTL > 0 && s.lru.Len() > 0 {
		ent := s.lru.Back().Value.(*lruEnt)
		if _, ok := s.cells[ent.path]; ok && time.Since(ent.last) >= s.IdleTTL {
			return true
		}
	}
	return false
}

// evictOne picks the least-recently-used evictable cell, removes it, then stops
// its capture (Drop) and closes it outside the lock.
// Forget closes a locally cached cell (if open) and deletes its local SQLite
// files. It is used when this node no longer owns the cell (ADR-115): the next
// open re-hydrates from the bucket, so a non-owner can never keep serving a
// stale local copy. Calls made through BeginRequest(key) are respected: we wait
// for in-flight requests to drain before closing.
func (s *Store) Forget(ctx context.Context, sc cell.Scope) error {
	if s.Pin != nil && s.Pin(sc) {
		return nil
	}
	return s.forget(ctx, sc, nil)
}

// ForgetWithVerify evicts a cell only when verify (run under the eviction gate,
// with every in-flight request drained) returns nil. The disk janitor uses it to
// re-check that the bucket manifest still covers the cell's current txid, so a
// write acked after the eligibility check cannot be deleted.
func (s *Store) ForgetWithVerify(ctx context.Context, sc cell.Scope, verify func() error) error {
	if s.Pin != nil && s.Pin(sc) {
		return nil
	}
	return s.forget(ctx, sc, verify)
}

// TryForget evicts only when the cell is idle. Unlike forget it never waits
// for in-flight requests, so a request-path caller cannot deadlock against a
// busy request that still needs Cell. Returns false when the caller should
// retry later.
func (s *Store) TryForget(ctx context.Context, sc cell.Scope, verify func() error) (bool, error) {
	if s.Pin != nil && s.Pin(sc) {
		return false, nil
	}
	return s.TryInvalidate(ctx, sc, verify)
}

// Invalidate removes an obsolete local replica even when it is pinned. Pin only
// protects residency; it cannot authorize reading a stale ownership lineage.
func (s *Store) Invalidate(ctx context.Context, sc cell.Scope) error {
	return s.forget(ctx, sc, nil)
}

// TryInvalidate is the nonblocking ownership-invalidation path. It preserves
// request/open gates and verification, but intentionally bypasses residency Pin.
func (s *Store) TryInvalidate(ctx context.Context, sc cell.Scope, verify func() error) (bool, error) {
	p, err := s.Path(sc)
	if err != nil {
		return false, err
	}
	key := sc.String()
	s.mu.Lock()
	if s.evicting[key] || s.opening[key] || s.busy[key] > 0 {
		s.mu.Unlock()
		return false, nil
	}
	s.evicting[key] = true
	s.mu.Unlock()
	if verify != nil {
		if err := verify(); err != nil {
			s.mu.Lock()
			delete(s.evicting, key)
			s.cond.Broadcast()
			s.mu.Unlock()
			return false, err
		}
	}
	s.mu.Lock()
	c := s.cells[p]
	s.mu.Unlock()
	if err := s.stopBeforeRemoval(ctx, sc, c, verify); err != nil {
		s.finishEviction(key)
		return false, err
	}
	s.mu.Lock()
	if c != nil {
		delete(s.cells, p)
		if e := s.byPath[p]; e != nil {
			s.lru.Remove(e)
			delete(s.byPath, p)
		}
	}
	s.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
	for _, path := range []string{p, p + "-wal", p + "-shm", pagedMarkerPath(p)} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			s.mu.Lock()
			delete(s.evicting, key)
			s.cond.Broadcast()
			s.mu.Unlock()
			return false, err
		}
	}
	s.mu.Lock()
	delete(s.evicting, key)
	s.cond.Broadcast()
	s.mu.Unlock()
	if s.OnForget != nil {
		s.OnForget(sc)
	}
	s.evicted.Add(1)
	return true, nil
}

func (s *Store) forget(ctx context.Context, sc cell.Scope, verify func() error) error {
	p, err := s.Path(sc)
	if err != nil {
		return err
	}
	key := sc.String()
	// Wait for in-flight requests without holding s.mu: a busy request may call
	// Cell and need the store locks. New Cell/BeginRequest callers wait on
	// evicting, so no new request can enter the cell once it is set.
	s.mu.Lock()
	// Wait for the eviction gate and for in-flight requests WITHOUT setting
	// evicting first: an in-flight request may still call Cell, and Cell waits
	// on evicting. Setting it before the drain deadlocks the store whenever a
	// request is between BeginRequest and its first Cell call.
	if err := s.waitLocked(ctx, func() bool { return s.evicting[key] || s.opening[key] || s.busy[key] > 0 }); err != nil {
		s.mu.Unlock()
		return err
	}
	s.evicting[key] = true
	s.mu.Unlock()

	if verify != nil {
		if err := verify(); err != nil {
			s.mu.Lock()
			delete(s.evicting, key)
			s.cond.Broadcast()
			s.mu.Unlock()
			return err
		}
	}

	// All in-flight requests have drained and evicting keeps new Cell/BeginRequest
	// callers out for this scope; unrelated scopes proceed independently.
	s.mu.Lock()
	c := s.cells[p]
	s.mu.Unlock()
	if err := s.stopBeforeRemoval(ctx, sc, c, verify); err != nil {
		s.finishEviction(key)
		return err
	}
	if c != nil {
		if err := c.Close(); err != nil {
			s.finishEviction(key)
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		s.finishEviction(key)
		return err
	}
	s.mu.Lock()
	if c != nil {
		delete(s.cells, p)
		if e := s.byPath[p]; e != nil {
			s.lru.Remove(e)
			delete(s.byPath, p)
		}
	}
	s.mu.Unlock()

	var removeErr error
	for _, path := range []string{p, p + "-wal", p + "-shm", pagedMarkerPath(p)} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
			break
		}
	}
	s.mu.Lock()
	delete(s.evicting, key)
	s.cond.Broadcast()
	s.mu.Unlock()
	if s.OnForget != nil {
		s.OnForget(sc)
	}
	if removeErr != nil {
		return removeErr
	}
	s.evicted.Add(1)
	return nil
}

func (s *Store) evictOne(ctx context.Context) bool {
	// A deferred oldest cell must not block unrelated eligible cells.
	skipped := make(map[string]bool)
	for {
		if ctx.Err() != nil {
			return false
		}
		s.mu.Lock()
		var c *Cell
		var path string
		var idle bool
		for e := s.lru.Back(); e != nil; e = e.Prev() {
			ent := e.Value.(*lruEnt)
			cc := s.cells[ent.path]
			if cc == nil {
				s.lru.Remove(e)
				delete(s.byPath, ent.path)
				continue
			}
			key := cc.Scope.String()
			if skipped[key] || s.busy[key] > 0 || s.evicting[key] || s.opening[key] || (s.Pin != nil && s.Pin(cc.Scope)) {
				continue
			}
			// The oldest entry may be protected. Do not let its age make a
			// different, recently used cell eligible for idle eviction.
			overCap := s.MaxOpenCells > 0 && len(s.cells) > s.MaxOpenCells
			entryIdle := s.IdleTTL > 0 && time.Since(ent.last) >= s.IdleTTL
			if !overCap && !entryIdle {
				continue
			}
			s.evicting[key] = true
			path = ent.path
			c = cc
			idle = entryIdle
			break
		}
		s.mu.Unlock()
		if c == nil {
			return false
		}
		if s.EvictionReady != nil && !s.EvictionReady(ctx, c) {
			s.finishEviction(c.Scope.String())
			skipped[c.Scope.String()] = true
			continue
		}
		if err := s.stopBeforeRemoval(ctx, c.Scope, c, nil); err != nil {
			s.finishEviction(c.Scope.String())
			return false
		}
		if s.BeforeEvict != nil {
			s.BeforeEvict(ctx, c.Scope, idle)
		}
		s.mu.Lock()
		delete(s.cells, path)
		if e := s.byPath[path]; e != nil {
			s.lru.Remove(e)
			delete(s.byPath, path)
		}
		s.mu.Unlock()
		_ = c.Close()
		s.mu.Lock()
		delete(s.evicting, c.Scope.String())
		s.cond.Broadcast()
		s.mu.Unlock()
		if s.OnEvicted != nil {
			s.OnEvicted(c.Scope)
		}
		s.evicted.Add(1)
		return true
	}
}

// The eviction gate excludes new opens, but the resident entry stays intact
// until capture has actually stopped. Drop must never reenter Store.Cell.
func (s *Store) stopBeforeRemoval(ctx context.Context, sc cell.Scope, c *Cell, verify func() error) error {
	if c != nil && s.Drop != nil {
		if err := s.Drop(ctx, sc); err != nil {
			return err
		}
		if verify != nil {
			if err := verify(); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (s *Store) finishEviction(key string) {
	s.mu.Lock()
	delete(s.evicting, key)
	s.cond.Broadcast()
	s.mu.Unlock()
}

// Limits reports the configured resident-handle cap and idle TTL.
func (s *Store) Limits() (maxOpenCells int, idleTTL time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.MaxOpenCells, s.IdleTTL
}

// Stats reports cache size and eviction counters for metrics/diagnostics.
func (s *Store) Stats() (openCells int, evicted, sweeps uint64) {
	s.mu.Lock()
	openCells = len(s.cells)
	s.mu.Unlock()
	return openCells, s.evicted.Load(), s.sweeps.Load()
}

// IsOpen reports whether a cell handle is currently resident (cached) here. A
// closed (evicted) cell is idle and safe for rebalance to move.
func (s *Store) IsOpen(sc cell.Scope) bool {
	p, err := s.Path(sc)
	if err != nil {
		return false
	}
	s.mu.Lock()
	_, ok := s.cells[p]
	s.mu.Unlock()
	return ok
}

// DeleteNamespace rejects local admission, drains opens/requests and closes
// cached cells before removing the directory. DataDir must be exclusively owned
// by this Store; this local gate does not replace distributed control fencing.
func (s *Store) DeleteNamespace(ctx context.Context, ns string) error {
	if err := (cell.Scope{Namespace: ns, Class: "_", ID: "_"}).Validate(); err != nil {
		return fmt.Errorf("cellstore: invalid namespace")
	}
	dir := filepath.Join(s.DataDir, "cells", ns)
	s.mu.Lock()
	if s.deleting[ns] {
		s.mu.Unlock()
		return ErrNamespaceDeleting
	}
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.deleting == nil {
		s.deleting = make(map[string]bool)
	}
	s.deleting[ns] = true
	// Wake Cell/BeginRequest waiters so a pinned request can be rejected and
	// call end rather than deadlocking against its own namespace drain.
	s.cond.Broadcast()
	defer func() {
		s.mu.Lock()
		delete(s.deleting, ns)
		s.cond.Broadcast()
		s.mu.Unlock()
	}()
	prefix := ns + "/"
	if err := s.waitLocked(ctx, func() bool {
		for key := range s.opening {
			if strings.HasPrefix(key, prefix) {
				return true
			}
		}
		for key := range s.evicting {
			if strings.HasPrefix(key, prefix) {
				return true
			}
		}
		for key, n := range s.busy {
			if n > 0 && strings.HasPrefix(key, prefix) {
				return true
			}
		}
		return false
	}); err != nil {
		s.mu.Unlock()
		return err
	}
	var scopes []cell.Scope
	for _, c := range s.cells {
		if c.Scope.Namespace == ns {
			scopes = append(scopes, c.Scope)
		}
	}
	s.mu.Unlock()
	for _, sc := range scopes {
		if err := s.forget(ctx, sc, nil); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.RemoveAll(dir)
}

// ForgetPrefix evicts every cached cell whose scope string starts with prefix,
// through the regular drain path (in-flight requests finish, capture stops via
// Drop) — used by the purge hook to drop a deleted worker's local DO cells
// (ADR-142). Returns the number of cells forgotten.
func (s *Store) ForgetPrefix(ctx context.Context, prefix string) (int, error) {
	if prefix == "" {
		return 0, fmt.Errorf("cellstore: empty prefix")
	}
	s.mu.Lock()
	var scopes []cell.Scope
	for _, c := range s.cells {
		if strings.HasPrefix(c.Scope.String(), prefix) {
			scopes = append(scopes, c.Scope)
		}
	}
	s.mu.Unlock()
	n := 0
	for _, sc := range scopes {
		if err := s.forget(ctx, sc, nil); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// Close closes every cached Cell. The Store must not be used afterwards.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for p, c := range s.cells {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(s.cells, p)
	}
	s.lru.Init()
	s.byPath = map[string]*list.Element{}
	return firstErr
}

// LocalScopes walks the cell store and returns every scope that has a database
// file on this node. It is a cold path used by the wake-index repair loop
// (ADR-177) and diagnostics; entries are sorted so a rotating cursor is stable.
func (s *Store) LocalScopes() ([]cell.Scope, error) {
	root := filepath.Join(s.DataDir, "cells")
	nsDirs, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []cell.Scope
	for _, ns := range nsDirs {
		if !ns.IsDir() {
			continue
		}
		classDirs, cerr := os.ReadDir(filepath.Join(root, ns.Name()))
		if cerr != nil {
			continue
		}
		for _, cl := range classDirs {
			if !cl.IsDir() {
				continue
			}
			files, ferr := os.ReadDir(filepath.Join(root, ns.Name(), cl.Name()))
			if ferr != nil {
				continue
			}
			for _, f := range files {
				name := f.Name()
				if f.IsDir() || !strings.HasSuffix(name, ".db") {
					continue
				}
				sc := cell.Scope{Namespace: ns.Name(), Class: cl.Name(), ID: strings.TrimSuffix(name, ".db")}
				if sc.Validate() == nil {
					out = append(out, sc)
				}
			}
		}
	}
	return out, nil
}

// PendingTimerMin reads a cell's earliest pending timer without migrating or
// writing the schema. has is false when the cell has no timers table; min is 0
// when the table exists but holds no pending row. A sparse (paged) cell that is
// not mounted through the paged VFS is skipped rather than read as zeros.
func PendingTimerMin(ctx context.Context, path string) (min int64, has bool, err error) {
	if _, _, _, _, exists, _, err := readPagedMarker(path); err != nil {
		return 0, false, err
	} else if exists && !pagedvfs.IsPaged(path) {
		return 0, false, nil
	}
	// The scanner may have listed this path before ownership invalidation
	// removed it. Never recreate it: existence would suppress cold hydration
	// and turn the next open into an empty, apparently authoritative cell.
	// Do not force journal_mode=WAL: even a read-only scan of a valid DELETE
	// journal database would then attempt a write and fail.
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: path, RawQuery: "mode=ro&_busy_timeout=5000"}).String()
	if pagedvfs.IsPaged(path) {
		dsn += "&vfs=" + pagedvfs.VFSName
	}
	db, err := sql.Open(DriverName, dsn)
	if err != nil {
		return 0, false, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var name string
	format, ferr := DetectSchemaFormat(ctx, db)
	if ferr != nil {
		return 0, false, ferr
	}
	table := "_cf_timers"
	if format == SchemaLegacy {
		table = "timers"
	}
	if qerr := db.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&name); qerr != nil {
		if errors.Is(qerr, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, qerr
	}
	var m sql.NullInt64
	if qerr := db.QueryRowContext(ctx, `SELECT MIN(due_ms) FROM `+table).Scan(&m); qerr != nil {
		return 0, false, qerr
	}
	if !m.Valid {
		return 0, true, nil
	}
	return m.Int64, true, nil
}

// Path returns the SQLite file path for a scope.
func (s *Store) Path(sc cell.Scope) (string, error) {
	if err := sc.Validate(); err != nil {
		return "", err
	}
	dir := filepath.Join(s.DataDir, "cells", sc.Namespace, sc.Class)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return filepath.Join(dir, sc.ID+".db"), nil
}

// Open opens (creating if needed) a fresh, caller-owned SQLite handle for a
// scope. The caller must Close it. For hot paths, prefer the cached Store.Cell.
func (s *Store) Open(ctx context.Context, sc cell.Scope) (*Cell, error) {
	p, err := s.Path(sc)
	if err != nil {
		return nil, err
	}
	return openCellModeFormat(ctx, sc, p, false, s.Maintenance, s.NativeSchema && sc.IsReservedClass())
}

// openCell opens and migrates a cell database at an explicit path. paged opens
// the main database through the paged VFS (ADR-160), which faults pages on use.
func openCell(ctx context.Context, sc cell.Scope, p string, paged bool) (*Cell, error) {
	return openCellMode(ctx, sc, p, paged, false)
}

func openCellMode(ctx context.Context, sc cell.Scope, p string, paged, maintenance bool) (*Cell, error) {
	return openCellModeFormat(ctx, sc, p, paged, maintenance, false)
}

func openCellModeFormat(ctx context.Context, sc cell.Scope, p string, paged, maintenance, native bool) (*Cell, error) {
	// A path registered with the paged VFS must always open through it, however
	// the caller reached us: reading a sparse file with the base VFS would
	// return zeros.
	if !paged {
		paged = pagedvfs.IsPaged(p)
	}
	if _, _, _, _, exists, _, err := readPagedMarker(p); err != nil {
		return nil, err
	} else if exists && !paged {
		return nil, fmt.Errorf("%w: %s", ErrPagedCacheUnusable, p)
	}
	_, statErr := os.Stat(p)
	fresh := errors.Is(statErr, os.ErrNotExist)
	if statErr != nil && !fresh {
		return nil, statErr
	}
	if maintenance && fresh {
		return nil, fmt.Errorf("cellstore: maintenance requires existing database")
	}
	// Probe before OpenDSN enables WAL or performs any bootstrap writes.
	if !fresh {
		probeDSN := (&url.URL{Scheme: "file", OmitHost: true, Path: p, RawQuery: "mode=ro"}).String()
		if paged {
			// Page faults populate the sparse cache, so the VFS needs an RW fd;
			// query_only still forbids SQL writes and no WAL setup is requested.
			probeDSN = (&url.URL{Scheme: "file", OmitHost: true, Path: p, RawQuery: "mode=rw&_query_only=1&vfs=" + pagedvfs.VFSName}).String()
		}
		probe, err := sql.Open(driverForScope(sc), probeDSN)
		if err != nil {
			return nil, err
		}
		format, err := DetectSchemaFormat(ctx, probe)
		_ = probe.Close()
		if err != nil {
			return nil, err
		}
		if (format == SchemaLegacy && !maintenance) || (native && format != SchemaNative) {
			return nil, ErrMigrationRequired
		}
	}
	dsn := OpenDSN(p)
	if paged {
		dsn += "&vfs=" + pagedvfs.VFSName
	}
	db, err := sql.Open(driverForScope(sc), dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // every main write uses one observed physical connection
	db.SetMaxIdleConns(1)
	format, err := prepareCellSchema(ctx, db, fresh, maintenance, native)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	c := &Cell{DB: db, Scope: sc, Path: p, paged: paged, legacy: format == SchemaLegacy, maintenance: maintenance, nativeFormat: format == SchemaNative}
	if !c.nativeFormat {
		if err := c.loadTxID(ctx); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	if !c.legacy {
		c.kvUpsert, err = db.PrepareContext(ctx, kvUpsertSQL)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if sc.Class == "__kv__" && !maintenance {
		c.kvReaders, err = c.openQueryOnlyDB(3)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

// loadTxID reads the persisted txid into the in-memory mirror. Callers hold
// writeMu (or run before the Cell is shared).
func (c *Cell) loadTxID(ctx context.Context) error {
	if c.nativeFormat {
		return ErrNativeProgress
	}
	if c.txidOK {
		return nil
	}
	var text string
	meta, err := metadataTable(ctx, c.DB)
	if err != nil {
		return err
	}
	if err := c.DB.QueryRowContext(ctx, `SELECT v FROM `+meta+` WHERE k='txid'`).Scan(&text); err != nil {
		return err
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return fmt.Errorf("cellstore: bad txid %q: %w", text, err)
	}
	c.txid, c.txidOK = n, true
	return nil
}

const kvUpsertSQL = `INSERT INTO _cf_kv(key, value, meta, updated_ms, expires_ms) VALUES(?,?,?,?,?)
	ON CONFLICT(key) DO UPDATE SET value=excluded.value, meta=excluded.meta, updated_ms=excluded.updated_ms, expires_ms=excluded.expires_ms`

func migrate(ctx context.Context, db *sql.DB) error {
	return migrateFormat(ctx, db, false)
}

func migrateFormat(ctx context.Context, db *sql.DB, native bool) error {
	const schema = `
CREATE TABLE IF NOT EXISTS _cf_kv (
  key   TEXT PRIMARY KEY,
  value BLOB NOT NULL,
  meta  BLOB,
  updated_ms INTEGER NOT NULL,
  expires_ms INTEGER NOT NULL DEFAULT 0
);
`
	if native {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, schema+nativeExpiryIndexSQL); err != nil {
			return err
		}
		return tx.Commit()
	}
	const metadata = `CREATE TABLE IF NOT EXISTS _cf_cell_meta (
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);
INSERT OR IGNORE INTO _cf_cell_meta(k, v) VALUES ('created_ms', CAST(strftime('%s','now') AS TEXT) || '000');
`
	if _, err := db.ExecContext(ctx, schema+metadata); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO _cf_cell_meta(k,v) VALUES('txid','1'),('_cf_schema_format','1')`); err != nil {
		return err
	}
	return ensureKVExpires(ctx, db)
}

// ensureKVExpires adds the expires_ms column to a pre-existing kv table (the
// CREATE TABLE IF NOT EXISTS above only creates it for fresh databases) and
// always ensures the partial expiry index.
//
// The index must be created here rather than in the schema block: legacy tables
// lack the column, so an index in the schema would fail before the ALTER runs.
// Without it, NextExpiry/DeleteExpired (the TTL sweeper) scan the whole table
// (ADR-157 regression fix).
func ensureKVExpires(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(_cf_kv)`)
	if err != nil {
		return err
	}
	hasExpires := false
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt any
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return err
		}
		if name == "expires_ms" {
			hasExpires = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if !hasExpires {
		if _, err := db.ExecContext(ctx, `ALTER TABLE _cf_kv ADD COLUMN expires_ms INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	_, err = db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS _cf_kv_expires ON _cf_kv(expires_ms) WHERE expires_ms > 0`)
	return err
}

// OpenAt opens an existing SQLite database file directly (e.g. a restored
// snapshot). The scope is advisory and may be left zero.
func OpenAt(ctx context.Context, path string) (*Cell, error) {
	return openCell(ctx, cell.Scope{}, path, false)
}

// Cell is a single cell's SQLite database handle.
//
// It keeps a second connection free for a long-running read transaction (the
// WAL read lock) so a controlled TRUNCATE checkpoint can be taken without
// losing frames the capture has not consumed. See AcquireReadLock.
type Cell struct {
	// Ephemeral belongs to this resident handle only; never replicated or restored.
	Ephemeral sync.Map

	DB     *sql.DB
	Scope  cell.Scope
	Path   string
	closed atomic.Bool

	// writeMu serializes write transactions in-process. SQLite allows one
	// writer, so without it concurrent writers collide and retry on
	// SQLITE_BUSY, which lowers throughput as concurrency rises. It also guards
	// txid, the in-memory mirror of cell_meta.txid that Tx advances without a
	// read-back. The mirror is safe because exactly one process owns a cell at a
	// time and writeMu serializes the transactions within it; it is reloaded from
	// cell_meta on open, so a restart or a takeover continues the sequence.
	writeMu           sync.Mutex
	txid              uint64
	txidOK            bool
	ticketSerial      uint64           // activation-local request identity, never an LTX TXID
	recoveredPosition cell.LTXPosition // verified during admission, immutable
	commitObservation *commitObservation
	nativeCapture     bool // opt-in only after stable native baseline is staged
	captureEnded      atomic.Bool
	pristineRecovery  bool
	nativeFormat      bool
	ticketMu          sync.Mutex
	unprovedTickets   map[uint64]*ticketProof
	kvUpsert          *sql.Stmt
	kvReadMu          sync.RWMutex // drain active KV reads before closing or unregistering a paged file
	kvReaders         *sql.DB      // immutable for this resident handle; connections open on demand
	legacy            bool
	maintenance       bool

	readDB   *sql.DB // separate query-only pool; never an unobserved main writer
	readConn *sql.Conn
	readTx   *sql.Tx

	// paged marks a cell opened through the paged VFS; hydrateStop cancels its
	// background fill. Close releases both (ADR-160).
	paged       bool
	hydrateStop func()
}

// Paged reports whether this cell is backed by the paged VFS. A paged cell must
// finish its background hydrate before a full-page baseline is safe.
func (c *Cell) Paged() bool { return c.paged }

// PagedComplete reports whether the cell's local file is a full image. It is
// true for a non-paged cell and for a paged cell whose background hydrate has
// finished; only then is a full-page snapshot cheap and safe to take.
func (c *Cell) PagedComplete() bool { return !c.paged || pagedvfs.Complete(c.Path) }

// Closed reports whether the cell's SQLite handle has been closed (e.g. by an
// eviction racing a caller). Callers that lazily initialize per-cell state can
// re-fetch the cell and retry instead of failing (ADR-272).
func (c *Cell) Closed() bool { return c.closed.Load() }

// Close closes the cell.
func (c *Cell) Close() error {
	if c.closed.Load() {
		return nil
	}
	var pagedTxID uint64
	pagedTxKnown := false
	if c.paged {
		if txid, err := c.TxID(context.Background()); err == nil {
			pagedTxID, pagedTxKnown = txid, true
		}
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return nil
	}
	c.closed.Store(true)
	c.kvReadMu.Lock()
	defer c.kvReadMu.Unlock()
	c.Ephemeral.Clear()
	_ = c.ReleaseReadLock(context.Background())
	if c.kvUpsert != nil {
		_ = c.kvUpsert.Close()
		c.kvUpsert = nil
	}
	var readerErr error
	if c.kvReaders != nil {
		readerErr = c.kvReaders.Close()
	}
	err := errors.Join(readerErr, c.DB.Close())
	if c.hydrateStop != nil {
		c.hydrateStop()
		c.hydrateStop = nil
	}
	if c.paged {
		// Only mark the cache clean after SQLite closed successfully; otherwise
		// leave it dirty so the next open fails closed instead of rebuilding from
		// a bucket cut that may lag the local file.
		if pagedTxKnown && err == nil {
			err = persistPagedTxID(c.Path, pagedTxID, true)
		}
		// The local file is a cache and must be re-registered on the next open;
		// keep the bytes (eviction snapshot) but drop the VFS registration.
		pagedvfs.Release(c.Path)
		c.paged = false
	}
	return err
}

func (c *Cell) openQueryOnlyDB(maxConnections int) (*sql.DB, error) {
	query := "mode=ro&_query_only=1"
	if c.paged {
		// Page faults need a writable cache fd even for query-only SQL.
		query = "mode=rw&_query_only=1&vfs=" + pagedvfs.VFSName
	}
	db, err := sql.Open(driverForScope(c.Scope), (&url.URL{Scheme: "file", OmitHost: true, Path: c.Path, RawQuery: query}).String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(maxConnections)
	db.SetMaxIdleConns(maxConnections)
	return db, nil
}

// AcquireReadLock opens a long-running read transaction on a dedicated
// connection. It pins the WAL read mark, so an automatic PASSIVE checkpoint can
// backfill but never reset the WAL under the capture. Idempotent.
func (c *Cell) AcquireReadLock(ctx context.Context) error {
	if c.readTx != nil {
		return nil
	}
	readDB, err := c.openQueryOnlyDB(1)
	if err != nil {
		return err
	}
	conn, err := readDB.Conn(ctx)
	if err != nil {
		_ = readDB.Close()
		return err
	}
	// The cell owns this WAL pin until rotation or close. The caller context
	// still bounds connection acquisition and the first read below.
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		_ = conn.Close()
		_ = readDB.Close()
		return err
	}
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(1) FROM sqlite_schema`).Scan(&n); err != nil {
		_ = tx.Rollback()
		_ = conn.Close()
		_ = readDB.Close()
		return err
	}
	c.readDB, c.readConn, c.readTx = readDB, conn, tx
	return nil
}

// ReleaseReadLock ends the read-lock transaction. Idempotent.
func (c *Cell) ReleaseReadLock(_ context.Context) error {
	if c.readTx == nil {
		return nil
	}
	err := c.readTx.Rollback()
	_ = c.readConn.Close()
	_ = c.readDB.Close()
	c.readDB, c.readTx, c.readConn = nil, nil, nil
	return err
}

// CheckpointTruncate performs a safe TRUNCATE checkpoint: it releases the read
// lock so SQLite can reset the WAL, runs the checkpoint, then re-acquires the
// lock. The capture must re-baseline afterwards (the WAL salt rotates) and emit
// a full snapshot, which is what makes the truncation safe.
func (c *Cell) CheckpointTruncate(ctx context.Context) error {
	if c.commitObservation != nil {
		return errors.New("cellstore: observed WAL rotation requires a proved baseline and new observer lifecycle")
	}
	// Release the read lock if the caller is holding one; do not re-acquire it,
	// so a quiesced caller can truncate without pinning a connection. A short
	// busy timeout bounds the stall if another connection holds a read mark.
	_ = c.ReleaseReadLock(ctx)
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return err
	}
	_, _ = conn.ExecContext(ctx, "PRAGMA busy_timeout=500")
	err = checkpointTruncate(ctx, conn)
	_ = conn.Close()
	return err
}

// SafeCheckpoint pauses writers, truncates the WAL, and returns the committed
// txid watermark. It is the checkpointer hook the capture uses to bound per-cell
// WAL growth safely (capture re-baselines with a full snapshot afterwards).
func (c *Cell) SafeCheckpoint(ctx context.Context) (uint64, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.CheckpointTruncate(ctx); err != nil {
		return 0, err
	}
	if err := c.loadTxID(ctx); err != nil {
		return 0, err
	}
	if c.paged {
		if err := persistPagedTxID(c.Path, c.txid, false); err != nil {
			return 0, err
		}
	}
	return c.txid, nil
}

// Put writes a key/value with optional metadata.
func (c *Cell) Put(ctx context.Context, key string, value, meta []byte) error {
	_, err := c.PutTx(ctx, key, value, meta)
	return err
}

// Tx runs fn in one SQLite transaction and advances the cell txid in the same
// transaction, returning the committed txid. Every captured write must use it:
// capture derives one txid per WAL transaction, so a logical write that commits
// more than once (or bumps the txid in a separate commit) would desynchronise the
// txid watermark and let Wait() release an ack before the write is durable.
func (c *Cell) Tx(ctx context.Context, fn func(tx *sql.Tx) error) (uint64, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.legacy {
		return 0, ErrMigrationRequired
	}
	tx, err := c.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return 0, err
	}
	if c.nativeCapture || c.nativeFormat {
		if c.ticketSerial == math.MaxUint64 {
			return 0, ErrInvalidCaptureTicket
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		c.ticketSerial++
		return c.ticketSerial, nil
	}
	if err := c.loadTxID(ctx); err != nil {
		return 0, err
	}
	next := c.txid + 1
	if _, err := tx.ExecContext(ctx, `UPDATE _cf_cell_meta SET v=? WHERE k='txid'`, strconv.FormatUint(next, 10)); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	c.txid = next
	return next, nil
}

// txNoBump runs fn in one transaction WITHOUT advancing the txid. It exists so
// benchmarks can isolate the txid bookkeeping cost; production writes must use
// Tx so capture's durability watermark covers them.
func (c *Cell) txNoBump(ctx context.Context, fn func(tx *sql.Tx) error) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	tx, err := c.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// PutTx writes a key/value and advances the cell txid in one SQLite
// transaction, returning the committed txid.
func (c *Cell) PutTx(ctx context.Context, key string, value, meta []byte) (uint64, error) {
	return c.PutTxOpts(ctx, key, value, meta, 0)
}

// PutTxOpts writes a key/value with optional metadata and an absolute expiry
// (unix millis; 0 = never expires) in one transaction, returning the txid.
func (c *Cell) PutTxOpts(ctx context.Context, key string, value, meta []byte, expiresMs int64) (uint64, error) {
	now := time.Now().UnixMilli()
	if expiresMs > 0 && expiresMs <= now {
		expiresMs = now // already expired: still stored, filtered out on read
	}
	return c.Tx(ctx, func(tx *sql.Tx) error {
		if c.kvUpsert != nil {
			_, err := tx.StmtContext(ctx, c.kvUpsert).ExecContext(ctx, key, value, meta, now, expiresMs)
			return err
		}
		_, err := tx.ExecContext(ctx, kvUpsertSQL, key, value, meta, now, expiresMs)
		return err
	})
}

// PutOpts is PutTxOpts without returning the txid.
func (c *Cell) PutOpts(ctx context.Context, key string, value, meta []byte, expiresMs int64) error {
	_, err := c.PutTxOpts(ctx, key, value, meta, expiresMs)
	return err
}

// ErrConditionFailed is returned by PutTxIf when the target key's existence
// state does not satisfy the caller's condition: the transaction rolled back
// and nothing committed (the cell txid is untouched, so capture has nothing
// to wait for). The condition is an existence check, not a value or version
// comparison, so an unrelated key's write never affects it.
var ErrConditionFailed = errors.New("cellstore: condition failed")

// PutTxCondition is an existence precondition for PutTxIf, mirroring the
// platform-facing semantics of "onlyIf" (an entry platform's capability KV).
type PutTxCondition int

const (
	// CondAbsent commits only when the key does not exist (create-if-absent;
	// distributed locks, idempotency guards).
	CondAbsent PutTxCondition = iota
	// CondPresent commits only when the key exists (value swaps on a live key).
	CondPresent
)

// PutTxIf is PutTxOpts guarded by an atomic existence check on the target
// key: the write commits only when the key's current state satisfies the
// condition (CondAbsent = key must not exist; CondPresent = key must exist).
// The check and the write run in the same transaction under the write mutex,
// so concurrent conditional writers serialize and exactly one wins. On a
// failed condition the transaction rolls back entirely — the cell txid is
// not advanced, nothing is captured, and ErrConditionFailed is returned.
// An expired-but-present row counts as absent (reads already treat expiry as
// absence, so locks guarded by TTL expire correctly).
func (c *Cell) PutTxIf(ctx context.Context, key string, value, meta []byte, expiresMs int64, cond PutTxCondition) (uint64, error) {
	now := time.Now().UnixMilli()
	if expiresMs > 0 && expiresMs <= now {
		expiresMs = now
	}
	txid, err := c.Tx(ctx, func(tx *sql.Tx) error {
		var exists bool
		if err := tx.QueryRowContext(ctx,
			`SELECT EXISTS(SELECT 1 FROM _cf_kv WHERE key=? AND (expires_ms=0 OR expires_ms>?))`,
			key, now).Scan(&exists); err != nil {
			return err
		}
		if (cond == CondAbsent && exists) || (cond == CondPresent && !exists) {
			return ErrConditionFailed
		}
		if c.kvUpsert != nil {
			_, err := tx.StmtContext(ctx, c.kvUpsert).ExecContext(ctx, key, value, meta, now, expiresMs)
			return err
		}
		_, err := tx.ExecContext(ctx, kvUpsertSQL, key, value, meta, now, expiresMs)
		return err
	})
	if errors.Is(err, ErrConditionFailed) {
		return 0, ErrConditionFailed
	}
	return txid, err
}

// IncrTx atomically adds delta to a key's unsigned integer value in one
// transaction and returns the new value and the committed txid. A missing key
// counts as 0 (so a plain IncrTx initializes it). The value is the decimal
// string of the counter; other formats are rejected. The whole read-add-write
// runs inside c.Tx under the write mutex, so concurrent incrementers are
// serialized and none can observe an intermediate value. meta (nil = keep
// existing metadata on an increment; only used when the key is created or
// expiresMs refreshes the row) and expiresMs follow PutTxOpts semantics.
func (c *Cell) IncrTx(ctx context.Context, key string, delta, expiresMs int64, meta []byte) (int64, uint64, error) {
	now := time.Now().UnixMilli()
	if expiresMs > 0 && expiresMs <= now {
		expiresMs = now
	}
	var next int64
	txid, err := c.Tx(ctx, func(tx *sql.Tx) error {
		return c.incrTxIn(ctx, tx, key, delta, expiresMs, meta, now, &next)
	})
	return next, txid, err
}

// IncrTxIn is IncrTx's body for a caller that has already begun its own Tx
// (e.g. a condition-guarded increment). It must run inside c.Tx's
// transaction; it does not commit.
func (c *Cell) IncrTxIn(ctx context.Context, tx *sql.Tx, key string, delta, expiresMs int64, meta []byte, next *int64) error {
	now := time.Now().UnixMilli()
	if expiresMs > 0 && expiresMs <= now {
		expiresMs = now
	}
	return c.incrTxIn(ctx, tx, key, delta, expiresMs, meta, now, next)
}

func (c *Cell) incrTxIn(ctx context.Context, tx *sql.Tx, key string, delta, expiresMs int64, meta []byte, nowMs int64, next *int64) error {
	var cur []byte
	serr := tx.QueryRowContext(ctx,
		`SELECT value FROM _cf_kv WHERE key=? AND (expires_ms=0 OR expires_ms>?)`, key, nowMs).Scan(&cur)
	switch {
	case errors.Is(serr, sql.ErrNoRows):
		*next = delta
	case serr != nil:
		return serr
	default:
		v, perr := strconv.ParseInt(strings.TrimSpace(string(cur)), 10, 64)
		if perr != nil {
			return fmt.Errorf("cellstore: incr target is not an integer: %w", perr)
		}
		if (delta > 0 && v > math.MaxInt64-delta) || (delta < 0 && v < math.MinInt64-delta) {
			return errors.New("cellstore: incr overflow")
		}
		*next = v + delta
	}
	// Keep the existing metadata on a pure increment unless the caller supplied
	// new metadata explicitly.
	if meta == nil {
		var existing []byte
		if qerr := tx.QueryRowContext(ctx, `SELECT meta FROM _cf_kv WHERE key=?`, key).Scan(&existing); qerr == nil && len(existing) > 0 {
			meta = existing
		}
	}
	if c.kvUpsert != nil {
		_, werr := tx.StmtContext(ctx, c.kvUpsert).ExecContext(ctx,
			key, []byte(strconv.FormatInt(*next, 10)), meta, nowMs, expiresMs)
		return werr
	}
	_, werr := tx.ExecContext(ctx, kvUpsertSQL,
		key, []byte(strconv.FormatInt(*next, 10)), meta, nowMs, expiresMs)
	return werr
}

func (c *Cell) kvReadDB() *sql.DB {
	if c.kvReaders != nil {
		return c.kvReaders
	}
	return c.DB
}

// Get reads a key. Missing -> ErrNotFound.
func (c *Cell) Get(ctx context.Context, key string) (value, meta []byte, err error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	err = c.kvReadDB().QueryRowContext(ctx,
		`SELECT value, meta FROM _cf_kv WHERE key=? AND (expires_ms=0 OR expires_ms>?)`,
		key, time.Now().UnixMilli()).Scan(&value, &meta)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	return value, meta, err
}

// KVResult is one ordered result from GetMany. Found is false for a missing or
// expired key; Value and Meta are then nil.
type KVResult struct {
	Value []byte
	Meta  []byte
	Found bool
}

// GetMany reads keys through one SQLite connection and read transaction. The
// returned slice preserves input order and duplicates.
func (c *Cell) GetMany(ctx context.Context, keys []string) ([]KVResult, error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	out := make([]KVResult, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	conn, err := c.kvReadDB().Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `SELECT value, meta FROM _cf_kv WHERE key=? AND (expires_ms=0 OR expires_ms>?)`)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	now := time.Now().UnixMilli()
	for i, key := range keys {
		err := stmt.QueryRowContext(ctx, key, now).Scan(&out[i].Value, &out[i].Meta)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[i].Found = true
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// Delete removes a key and advances the txid in one transaction.
func (c *Cell) Delete(ctx context.Context, key string) error {
	_, err := c.Tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM _cf_kv WHERE key=?`, key)
		return err
	})
	return err
}

// prefixUpperBound returns the smallest string greater than every key that has
// prefix, for byte-wise (BINARY) comparison. It is the lexicographic successor
// of the prefix. ok is false when every byte is 0xff: such a prefix has no
// finite upper bound, and callers must omit the upper condition.
func prefixUpperBound(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0xff {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// List returns up to limit keys with the given prefix that sort after `after`,
// in ascending order (bounded KV-list primitive). limit <= 0 defaults to 100 and
// is capped at 1000.
func (c *Cell) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	lo := prefix
	if after != "" {
		lo = after + "\x00"
	}
	q := `SELECT key FROM _cf_kv WHERE key >= ? AND (expires_ms=0 OR expires_ms>?)`
	args := []any{lo, time.Now().UnixMilli()}
	if hi, ok := prefixUpperBound(prefix); ok {
		q += ` AND key < ?`
		args = append(args, hi)
	}
	q += ` ORDER BY key ASC LIMIT ?`
	args = append(args, limit)
	rows, err := c.kvReadDB().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// ListMeta is List with per-key metadata and expiry (for KV list with metadata).
func (c *Cell) ListMeta(ctx context.Context, prefix, after string, limit int) ([]KVEntry, error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	lo := prefix
	if after != "" {
		lo = after + "\x00"
	}
	q := `SELECT key, meta, expires_ms FROM _cf_kv WHERE key >= ? AND (expires_ms=0 OR expires_ms>?)`
	args := []any{lo, time.Now().UnixMilli()}
	if hi, ok := prefixUpperBound(prefix); ok {
		q += ` AND key < ?`
		args = append(args, hi)
	}
	q += ` ORDER BY key ASC LIMIT ?`
	args = append(args, limit)
	rows, err := c.kvReadDB().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []KVEntry
	for rows.Next() {
		var e KVEntry
		if err := rows.Scan(&e.Key, &e.Meta, &e.ExpiresMs); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// KVEntry is a KV row's key, metadata and absolute expiry (0 = never).
type KVEntry struct {
	Key       string
	Meta      []byte
	ExpiresMs int64
}

// NextExpiry returns the earliest future expiry across the cell's KV rows, or 0
// when none is set.
func (c *Cell) NextExpiry(ctx context.Context) (int64, error) {
	var next sql.NullInt64
	if err := c.DB.QueryRowContext(ctx, `SELECT MIN(expires_ms) FROM _cf_kv WHERE expires_ms>0`).Scan(&next); err != nil {
		return 0, err
	}
	if !next.Valid {
		return 0, nil
	}
	return next.Int64, nil
}

// DeleteExpired removes KV rows whose expiry has passed, in one captured
// transaction, and returns how many were deleted plus the next future expiry
// (0 = none). It is a no-op (no write) when nothing is due.
func (c *Cell) DeleteExpired(ctx context.Context, nowMs int64) (int, int64, error) {
	next, err := c.NextExpiry(ctx)
	if err != nil {
		return 0, 0, err
	}
	var due int
	if err := c.DB.QueryRowContext(ctx, `SELECT COUNT(1) FROM _cf_kv WHERE expires_ms>0 AND expires_ms<=?`, nowMs).Scan(&due); err != nil {
		return 0, 0, err
	}
	if due == 0 {
		if next > 0 && next <= nowMs {
			next = 0
		}
		return 0, next, nil
	}
	_, err = c.Tx(ctx, func(tx *sql.Tx) error {
		_, derr := tx.ExecContext(ctx, `DELETE FROM _cf_kv WHERE expires_ms>0 AND expires_ms<=?`, nowMs)
		return derr
	})
	if err != nil {
		return 0, 0, err
	}
	nx, err := c.NextExpiry(ctx)
	return due, nx, err
}

// Scan iterates keys with the given prefix (operator use; not for hot paths).
func (c *Cell) Scan(ctx context.Context, prefix string, fn func(key string, value, meta []byte) error) error {
	rows, err := c.DB.QueryContext(ctx, `SELECT key, value, meta FROM _cf_kv WHERE key LIKE ? ORDER BY key`, prefix+"%")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var v, m []byte
		if err := rows.Scan(&k, &v, &m); err != nil {
			return err
		}
		if err := fn(k, v, m); err != nil {
			return err
		}
	}
	return rows.Err()
}

// TxID returns the current monotonic transaction id from the in-memory mirror,
// loaded from cell_meta once per process. The mirror equals the persisted value
// after every committed Tx, so this is a cheap read on the write hot path.
func (c *Cell) TxID(ctx context.Context) (uint64, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.nativeCapture || c.nativeFormat {
		return 0, ErrNativeProgress
	}
	if err := c.loadTxID(ctx); err != nil {
		return 0, err
	}
	return c.txid, nil
}

// Snapshot writes a consistent copy of the database to dest using VACUUM INTO.
func (c *Cell) Snapshot(ctx context.Context, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	_ = os.Remove(dest)
	// VACUUM INTO does not accept bound parameters; escape single quotes.
	esc := strings.ReplaceAll(dest, "'", "''")
	_, err := c.DB.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s'", esc))
	return err
}

// WALPath returns the path of the write-ahead log file.
func (c *Cell) WALPath() string { return c.Path + "-wal" }

// SnapshotConsistent checkpoints and reads a full-page image while holding the
// cell write mutex. Without the lock a transaction could commit between the
// checkpoint and the txid read: its txid would be claimed by the snapshot
// watermark while its pages are still only in the fresh WAL, releasing an ack
// with no durable proof. SnapshotPages alone is only safe for a quiesced cell.
func (c *Cell) SnapshotConsistent(ctx context.Context) (uint64, uint32, uint32, map[uint32][]byte, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.CheckpointTruncate(ctx); err != nil {
		return 0, 0, 0, nil, err
	}
	if err := c.loadTxID(ctx); err != nil {
		return 0, 0, 0, nil, err
	}
	pageSize, commit, pages, err := c.SnapshotPages(ctx)
	return c.txid, pageSize, commit, pages, err
}

// SnapshotPartFunc receives one part of a streamed full-page snapshot.
//
// pages holds consecutive pages of pageSize bytes each, covering page numbers
// firstPage..firstPage+len(pages)-1. The slice and its page buffers are only
// valid for the duration of the call; a callback that retains page data must
// copy it. watermark is the cell's committed txid at the moment the image was
// taken (after the checkpoint), so every part can carry the same snapshot
// label.
type SnapshotPartFunc func(partIndex, total int, watermark uint64, pageSize, commit, firstPage uint32, pages [][]byte) error

// SnapshotStream checkpoints the cell and streams its full-page image to fn one
// bounded part at a time while holding the write mutex, so memory stays
// O(partBytes) even for a database far larger than RAM. fn runs under that lock
// (the snapshot semantics of SnapshotConsistent: the cell takes no new write
// through cellstore while the image is read), and the returned watermark is the
// committed txid the image corresponds to.
//
// Like SnapshotConsistent it is safe for a quiesced cell. A caller whose writers
// bypass the cell write mutex (for example sqlcapture.Writer, which serializes
// on its own mutex) must pause them across the call: a TRUNCATE checkpoint that
// cannot complete would leave the image older than the returned watermark.
//
// The image's page numbers are unchanged (no VACUUM): they match the WAL frames
// that later deltas carry. Callbacks are bounded batches of raw pages feeding
// one native LTX encoder, not independently encoded snapshot files.
// Any partBytes <= 0 uses an 8MiB page-read buffer.
func (c *Cell) SnapshotStream(ctx context.Context, partBytes int, fn SnapshotPartFunc) (watermark uint64, pageSize, commit uint32, err error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.CheckpointTruncate(ctx); err != nil {
		return 0, 0, 0, err
	}
	return c.snapshotStream(ctx, partBytes, fn)
}

// SnapshotStreamPages streams a full-page image from a database file the caller
// has already made consistent (CheckpointTruncate/SafeCheckpoint), exactly like
// SnapshotPages. Unlike SnapshotStream it does not checkpoint again, which keeps
// a capture checkpoint path from racing a live writer: a second TRUNCATE could
// leave the image (and the watermark it is labelled with) stale.
func (c *Cell) SnapshotStreamPages(ctx context.Context, partBytes int, fn SnapshotPartFunc) (watermark uint64, pageSize, commit uint32, err error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.snapshotStream(ctx, partBytes, fn)
}

// snapshotStream streams the database file at c.Path. The caller must either
// have checkpointed (SnapshotStreamPages) or accept that snapshotStream's own
// caller did (SnapshotStream).
func (c *Cell) snapshotStream(ctx context.Context, partBytes int, fn SnapshotPartFunc) (uint64, uint32, uint32, error) {
	if c.nativeFormat {
		return c.snapshotStreamAt(ctx, partBytes, 1, fn)
	}
	if err := c.loadTxID(ctx); err != nil {
		return 0, 0, 0, err
	}
	return c.snapshotStreamAt(ctx, partBytes, c.txid, fn)
}

func (c *Cell) snapshotStreamAt(ctx context.Context, partBytes int, watermark uint64, fn SnapshotPartFunc) (uint64, uint32, uint32, error) {
	const defaultPartBytes = 8 << 20
	if fn == nil {
		return 0, 0, 0, fmt.Errorf("cellstore: nil snapshot part callback")
	}
	if partBytes <= 0 {
		partBytes = defaultPartBytes
	}
	if c.paged {
		// Capture reads the file directly; every page must be materialized or
		// the snapshot would encode sparse zeros.
		if err := pagedvfs.HydrateAll(ctx, c.Path); err != nil {
			return 0, 0, 0, err
		}
		removePagedMarker(c.Path)
	}
	f, err := os.Open(c.Path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, 0, 0, err
	}
	if info.Size() < 100 {
		return 0, 0, 0, fmt.Errorf("cellstore: snapshot too small")
	}
	var header [100]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return 0, 0, 0, fmt.Errorf("cellstore: snapshot header: %w", err)
	}
	ps := uint32(binary.BigEndian.Uint16(header[16:18]))
	if ps == 1 {
		ps = 65536
	}
	if ps == 0 || info.Size()%int64(ps) != 0 {
		return 0, 0, 0, fmt.Errorf("cellstore: invalid page size %d for %d bytes", ps, info.Size())
	}
	if pages := info.Size() / int64(ps); pages > int64(math.MaxUint32) {
		return 0, 0, 0, fmt.Errorf("cellstore: snapshot has %d pages, want at most %d", pages, uint32(math.MaxUint32))
	}
	commit := uint32(info.Size() / int64(ps))
	if commit == 0 {
		return 0, 0, 0, fmt.Errorf("cellstore: snapshot has no pages")
	}
	perPart, err := snapshotPagesPerPart(ps, partBytes)
	if err != nil {
		return 0, 0, 0, err
	}
	total := (int(commit) + perPart - 1) / perPart
	// One bounded read buffer is reused for every part; the callback sees
	// sub-slices of it and must not retain them past the call.
	buf := make([]byte, perPart*int(ps))
	firstPage := uint32(1)
	for part := 0; part < total; part++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, 0, err
		}
		count := perPart
		if remaining := int(commit) - part*perPart; remaining < count {
			count = remaining
		}
		run := buf[:count*int(ps)]
		offset := int64(part*perPart) * int64(ps)
		if _, err := f.ReadAt(run, offset); err != nil {
			return 0, 0, 0, fmt.Errorf("cellstore: snapshot read pages %d..%d: %w", firstPage, firstPage+uint32(count)-1, err)
		}
		pages := make([][]byte, count)
		for i := range pages {
			pages[i] = run[i*int(ps) : (i+1)*int(ps)]
		}
		if err := fn(part, total, watermark, ps, commit, firstPage, pages); err != nil {
			return 0, 0, 0, fmt.Errorf("cellstore: snapshot part %d/%d: %w", part+1, total, err)
		}
		firstPage += uint32(count)
	}
	return watermark, ps, commit, nil
}

// snapshotPagesPerPart bounds the reusable raw-page read buffer. Native LTX
// framing, compressed pages, and the embedded index belong to the encoder;
// callback boundaries do not create additional headers or object-store files.
func snapshotPagesPerPart(pageSize uint32, partBytes int) (int, error) {
	if pageSize == 0 || partBytes < int(pageSize) {
		return 0, fmt.Errorf("cellstore: snapshot part budget %d too small for page size %d", partBytes, pageSize)
	}
	return partBytes / int(pageSize), nil
}

// SnapshotPages reads the database file as a full-page image
// (pageSize, commit, pages). It is the source for a KindSnapshot segment.
//
// The caller must have checkpointed first (CheckpointTruncate): after a
// checkpoint the WAL is backfilled, so the file is the current, consistent
// image and — unlike VACUUM INTO — its page numbers still match the WAL frames
// that later deltas carry.
func (c *Cell) SnapshotPages(ctx context.Context) (uint32, uint32, map[uint32][]byte, error) {
	if c.paged {
		// Capture reads the file directly (os.ReadFile); every page must be
		// materialized first or the snapshot would encode sparse zeros.
		if err := pagedvfs.HydrateAll(ctx, c.Path); err != nil {
			return 0, 0, nil, err
		}
		// The file is now a complete image; it no longer needs the paged VFS.
		removePagedMarker(c.Path)
	}
	return ReadDBPages(c.Path)
}

// ReadDBPages reads a SQLite database file as a full-page image
// (pageSize, commit, pages). The caller must ensure the file is a consistent
// image (e.g. after a checkpoint); page numbers match the WAL frames that
// later deltas carry. Used by capture and by the workerd actor supervisor.
func ReadDBPages(path string) (uint32, uint32, map[uint32][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(data) < 100 {
		return 0, 0, nil, fmt.Errorf("cellstore: snapshot too small")
	}
	pageSize := uint32(binary.BigEndian.Uint16(data[16:18]))
	if pageSize == 1 {
		pageSize = 65536
	}
	if pageSize == 0 || len(data)%int(pageSize) != 0 {
		return 0, 0, nil, fmt.Errorf("cellstore: invalid page size %d for %d bytes", pageSize, len(data))
	}
	commit := uint32(len(data) / int(pageSize))
	pages := make(map[uint32][]byte, commit)
	for pgno := uint32(1); pgno <= commit; pgno++ {
		off := (int(pgno) - 1) * int(pageSize)
		page := make([]byte, pageSize)
		copy(page, data[off:off+int(pageSize)])
		pages[pgno] = page
	}
	return pageSize, commit, pages, nil
}

// Checkpoint forces a WAL checkpoint (used by tests and shutdown).
// TRUNCATE resets the WAL file and rotates its salt.
func (c *Cell) Checkpoint(ctx context.Context) error {
	return checkpointTruncate(ctx, c.DB)
}

// SQLite reports a blocked checkpoint in its result row, not as a SQL error.
func checkpointTruncate(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) error {
	var busy, logFrames, checkpointed int
	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed); err != nil {
		return err
	}
	if busy != 0 {
		return fmt.Errorf("cellstore: checkpoint busy (%d of %d frames checkpointed)", checkpointed, logFrames)
	}
	return nil
}
