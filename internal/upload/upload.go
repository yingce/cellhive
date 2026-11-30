// Package upload batches replication segments into fewer object-store writes
// (group commit). This is the fleet posture's asynchronous bucket uploader.
package upload

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"cellhive/internal/cell"
)

// Sink writes a batch of segments for one scope/epoch.
type Sink interface {
	AppendBatch(ctx context.Context, s cell.Scope, epoch uint64, segments [][]byte) (string, string, error)
}

type item struct {
	live    *liveUpload
	scope   cell.Scope
	epoch   uint64
	seg     []byte
	segs    [][]byte      // non-nil for a pre-grouped batch (EnqueueBatchWait)
	done    chan error    // non-nil for EnqueueWait callers
	spoolID uint64        // >0 when the segment is persisted in the spool
	barrier chan struct{} // non-nil: flush prior items, then close
}

// liveUpload lets cold activation take queued work directly, even if another
// cell has stalled the shard. Exactly one caller owns the actual upload.
type liveUpload struct {
	it      item
	seq     uint64
	started bool
	done    chan struct{}
	err     error
}

// itemSegs returns the LTX segments carried by one item.
func itemSegs(it item) [][]byte {
	if len(it.segs) > 0 {
		return it.segs
	}
	if it.seg != nil {
		return [][]byte{it.seg}
	}
	return nil
}

func itemBytes(it item) int {
	if len(it.segs) > 0 {
		n := 0
		for _, seg := range it.segs {
			n += len(seg)
		}
		return n
	}
	return len(it.seg)
}

// Batcher accumulates segments and flushes them in batches. Uploads are
// sharded by scope so independent cells commit to the object store in parallel;
// a given scope always hashes to one shard, so per-scope segment order (and
// therefore the txid chain) is preserved.
type Batcher struct {
	sink        Sink
	log         *slog.Logger
	shards      []*shard
	maxSegments int
	maxBytes    int
	interval    time.Duration

	batches           atomic.Uint64
	segments          atomic.Uint64
	errors            atomic.Uint64
	dropped           atomic.Uint64
	discarded         atomic.Uint64
	enqueueCalls      atomic.Uint64
	enqueueNanos      atomic.Uint64
	syncFallbacks     atomic.Uint64
	syncFallbackNanos atomic.Uint64

	// Durable queue for async (RPO>0) uploads: persisted before enqueue,
	// removed on success, replayed on start and retried until it drains.
	spool          *Spool
	spoolErrors    atomic.Uint64
	deferred       atomic.Uint64
	replayed       atomic.Uint64
	replayInterval time.Duration
	onDurable      atomic.Value // func(cell.Scope, uint64), called after a successful upload

	// spoolHeld marks entries already sitting on a flush queue. Replay must not
	// upload them early; a crash drops this set and the next process replays
	// whatever files remain.
	spoolHoldMu   sync.Mutex
	spoolHeld     map[uint64]chan struct{}
	live          map[cell.Scope]map[*liveUpload]struct{}
	liveSeq       uint64
	unproven      map[cell.Scope]error
	batchInFlight map[cell.Scope]chan struct{}

	closeOnce sync.Once
}

// shard is one serial upload lane with its own queue and flush loop.
type shard struct {
	ch   chan item
	wake chan struct{}
	done chan struct{}
}

// New creates a batcher. Enqueue never blocks; if the queue is full it uploads
// synchronously so no acknowledged write is dropped.
func New(sink Sink, log *slog.Logger, maxSegments, maxBytes int, interval time.Duration) *Batcher {
	return NewSharded(sink, log, maxSegments, maxBytes, interval, 1)
}

// NewSharded creates a batcher with `shards` parallel upload lanes (>= 1). More
// shards let independent cells commit concurrently instead of serialising on one
// upload goroutine.
func NewSharded(sink Sink, log *slog.Logger, maxSegments, maxBytes int, interval time.Duration, shards int) *Batcher {
	if maxSegments <= 0 {
		maxSegments = 64
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	if interval <= 0 {
		interval = 20 * time.Millisecond
	}
	if shards < 1 {
		shards = 1
	}
	b := &Batcher{
		sink:        sink,
		log:         log,
		maxSegments: maxSegments,
		maxBytes:    maxBytes,
		interval:    interval,
	}
	per := 8192 / shards
	if per < 256 {
		per = 256
	}
	for i := 0; i < shards; i++ {
		b.shards = append(b.shards, &shard{
			ch:   make(chan item, per),
			wake: make(chan struct{}, 1),
			done: make(chan struct{}),
		})
	}
	return b
}

// SetSpool attaches a durable write-ahead spool for asynchronous uploads. It
// must be called before Start. Without a spool the batcher keeps its previous
// best-effort behavior (bounded retries, then dropped+alert).
func (b *Batcher) SetSpool(sp *Spool) {
	if b.replayInterval <= 0 {
		b.replayInterval = 5 * time.Second
	}
	b.spool = sp
}

// SetOnDurable registers a non-blocking hook invoked after a batch is durable.
// The hook must not wait for compaction; the caller may be the upload loop.
func (b *Batcher) SetOnDurable(fn func(cell.Scope, uint64)) {
	if fn == nil {
		return
	}
	b.onDurable.Store(fn)
}

func (b *Batcher) noteDurable(s cell.Scope, epoch uint64) {
	v := b.onDurable.Load()
	if v == nil {
		return
	}
	v.(func(cell.Scope, uint64))(s, epoch)
}

// shardFor picks the upload lane for a scope (stable, so per-scope order holds).
func (b *Batcher) shardFor(s cell.Scope) *shard {
	if len(b.shards) == 1 {
		return b.shards[0]
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(s.String()))
	return b.shards[int(h.Sum32())%len(b.shards)]
}

// Start runs the flush loops until Stop, then replays any spooled uploads left
// by a previous process (or a failure) in the background.
func (b *Batcher) Start(ctx context.Context) {
	for _, sh := range b.shards {
		go b.loop(ctx, sh)
	}
	if b.spool != nil {
		go b.replayLoop(ctx)
	}
}

// replayLoop retries spooled uploads until they succeed or the context ends.
func (b *Batcher) replayLoop(ctx context.Context) {
	interval := b.replayInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b.replayOnce(ctx)
		}
	}
}

// replayOnce uploads pending spooled entries oldest first in bounded windows and
// removes the ones that succeeded. Segment keys are txid-range named, so
// replaying out of band cannot corrupt the replica (idempotent PUTs). A failed
// window stops the pass; the next replay tick retries from the oldest entry.
func (b *Batcher) replayOnce(ctx context.Context) {
	for {
		before := b.spool.Count()
		entries, err := b.spool.LoadLimit(512)
		if err != nil {
			if b.log != nil {
				b.log.Warn("upload spool load failed", "err", err)
			}
			return
		}
		if len(entries) == 0 {
			return
		}
		b.replayEntries(ctx, entries)
		// Stop when a pass makes no progress (the remaining entries are all
		// failing); the next replay tick retries them from the oldest.
		if b.spool.Count() >= before {
			return
		}
	}
}

func (b *Batcher) replayEntries(ctx context.Context, entries []SpoolEntry) {
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		done, owned := b.claimReplay(e.ID)
		if !owned {
			continue
		}
		_ = b.replayEntry(ctx, e)
		b.finishReplay(e.ID, done)
	}
}

func (b *Batcher) claimReplay(id uint64) (chan struct{}, bool) {
	b.spoolHoldMu.Lock()
	defer b.spoolHoldMu.Unlock()
	if done := b.spoolHeld[id]; done != nil {
		return done, false
	}
	if !b.spool.contains(id) {
		return nil, false
	}
	if b.spoolHeld == nil {
		b.spoolHeld = make(map[uint64]chan struct{})
	}
	done := make(chan struct{})
	b.spoolHeld[id] = done
	return done, true
}

func (b *Batcher) finishReplay(id uint64, done chan struct{}) {
	b.spoolHoldMu.Lock()
	delete(b.spoolHeld, id)
	close(done)
	b.spoolHoldMu.Unlock()
}

func (b *Batcher) replayEntry(ctx context.Context, e SpoolEntry) error {
	retired := false
	var err error
	if sink, ok := b.sink.(interface {
		EpochRetired(context.Context, cell.Scope, uint64) (bool, error)
	}); ok {
		retired, err = sink.EpochRetired(ctx, e.Scope, e.Epoch)
		if err != nil {
			b.errors.Add(1)
			return err
		}
	}
	if !retired {
		err = b.appendBatch(ctx, e.Scope, e.Epoch, e.Segments)
	}
	if err != nil && !errors.Is(err, cell.ErrResourceDeleted) {
		b.errors.Add(1)
		if b.log != nil {
			b.log.Warn("spooled upload replay failed", "scope", e.Scope.String(), "epoch", e.Epoch, "err", err)
		}
		return err
	}
	if err := b.spool.Remove(e.ID); err != nil {
		b.spoolErrors.Add(1)
		return err
	}
	if retired || errors.Is(err, cell.ErrResourceDeleted) {
		b.discarded.Add(uint64(len(e.Segments)))
	} else {
		b.replayed.Add(1)
		b.batches.Add(1)
		b.segments.Add(uint64(len(e.Segments)))
	}
	return nil
}

func (b *Batcher) loop(ctx context.Context, sh *shard) {
	defer close(sh.done)
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()
	var pending []item
	var pendingBytes int
	flush := func() {
		if len(pending) == 0 {
			return
		}
		b.flushGroup(ctx, pending)
		pending = pending[:0]
		pendingBytes = 0
	}
	for {
		select {
		case <-ctx.Done():
			// Drain remaining queued items, then flush.
			for {
				select {
				case it := <-sh.ch:
					pending = append(pending, it)
				default:
					flush()
					return
				}
			}
		case it := <-sh.ch:
			if it.barrier != nil {
				flush()
				close(it.barrier)
				continue
			}
			pending = append(pending, it)
			pendingBytes += itemBytes(it)
			// The producer wake may win select before this item arrives here.
			// Re-arm it after dequeue so waiters never depend on the async timer.
			if it.done != nil {
				select {
				case sh.wake <- struct{}{}:
				default:
				}
			}
			if len(pending) >= b.maxSegments || pendingBytes >= b.maxBytes {
				flush()
			}
		case <-sh.wake:
			flush()
		case <-ticker.C:
			flush()
		}
	}
}

// A shard and a cold activation may both have work for the same cell.
func (b *Batcher) beginBatch(ctx context.Context, sc cell.Scope) (func(), error) {
	for {
		b.spoolHoldMu.Lock()
		active := b.batchInFlight[sc]
		if active == nil {
			if b.batchInFlight == nil {
				b.batchInFlight = make(map[cell.Scope]chan struct{})
			}
			active = make(chan struct{})
			b.batchInFlight[sc] = active
			b.spoolHoldMu.Unlock()
			return func() {
				b.spoolHoldMu.Lock()
				delete(b.batchInFlight, sc)
				close(active)
				b.spoolHoldMu.Unlock()
			}, nil
		}
		b.spoolHoldMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-active:
		}
	}
}

// flushGroup groups pending items by (scope, epoch) and uploads each group.
func (b *Batcher) flushGroup(ctx context.Context, items []item) {
	b.flushGroups(ctx, context.Background(), items)
}

func (b *Batcher) flushGroups(ctx, waitCtx context.Context, items []item) error {
	type group struct {
		scope    cell.Scope
		epoch    uint64
		segments [][]byte
		items    []item
	}
	var groups []*group
	index := map[string]*group{}
	for _, it := range items {
		key := it.scope.String() + "@" + itoa(it.epoch)
		g := index[key]
		if g == nil {
			g = &group{scope: it.scope, epoch: it.epoch}
			index[key] = g
			groups = append(groups, g)
		}
		g.items = append(g.items, it)
	}
	for _, g := range groups {
		end, err := b.beginBatch(waitCtx, g.scope)
		if err != nil {
			return err
		}
		// Claim only when this scope is about to reach the sink. Items for other
		// scopes in this batch remain available to independent activations.
		claimed := g.items[:0]
		b.spoolHoldMu.Lock()
		for _, it := range g.items {
			if it.live != nil {
				if it.live.started {
					continue
				}
				it.live.started = true
			}
			g.segments = append(g.segments, itemSegs(it)...)
			claimed = append(claimed, it)
		}
		b.spoolHoldMu.Unlock()
		g.items = claimed
		if len(g.items) == 0 {
			end()
			continue
		}

		// Bounded retries with backoff: a transient bucket error must not
		// silently drop the async copy of an already-acked write. A permanent
		// failure is counted and logged loudly (see docs/known-issues.md: no
		// durable retry queue yet).
		for attempt := 0; attempt < 3; attempt++ {
			if err = b.appendBatch(ctx, g.scope, g.epoch, g.segments); err == nil {
				break
			}
			if errors.Is(err, cell.ErrResourceDeleted) {
				break
			}
			if ctx.Err() != nil {
				// Canceled: stop retrying and record the cancellation rather than
				// the sink's transient error (the batch is deferred/dropped either
				// way; only the log/attribution should say "canceled").
				err = ctx.Err()
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(attempt+1) * 200 * time.Millisecond):
			}
		}
		if errors.Is(err, cell.ErrResourceDeleted) {
			for _, it := range g.items {
				if it.spoolID != 0 && b.spool != nil {
					if err := b.spool.Remove(it.spoolID); err != nil {
						b.spoolErrors.Add(1)
						continue
					}
				}
				b.discarded.Add(1)
			}
		} else if err != nil {
			// A spooled segment is not lost: its file stays for replay. Only a
			// segment we could not persist is really dropped (counted + alerted).
			b.errors.Add(1)
			for _, it := range g.items {
				if it.spoolID != 0 {
					b.deferred.Add(1)
				} else {
					b.dropped.Add(1)
				}
			}
			if b.log != nil {
				b.log.Warn("batch upload failed after retries", "scope", g.scope.String(), "epoch", g.epoch, "segments", len(g.segments), "spooled", g.items[0].spoolID != 0, "err", err)
			}
		} else {
			b.batches.Add(1)
			b.segments.Add(uint64(len(g.segments)))
			for _, it := range g.items {
				if it.spoolID != 0 && b.spool != nil {
					_ = b.spool.Remove(it.spoolID)
				}
			}
		}
		for _, it := range g.items {
			b.finishLive(it, err)
			if it.done != nil {
				it.done <- err
			}
		}
		end()
	}
	return nil
}

// errUploadSpoolUnavailable means the segment was not made durable locally, so
// the caller must upload it before acknowledging the write.
var errUploadSpoolUnavailable = errors.New("upload: spool unavailable")

// EnqueueSpool persists one segment and leaves it on the async flush queue.
// The caller may acknowledge after this returns. The segment joins the next
// 30s, segment-count, or 1MiB flush instead of becoming its own object. A
// missing or failed spool returns an error and does not acknowledge.
func (b *Batcher) EnqueueSpool(ctx context.Context, s cell.Scope, epoch uint64, seg []byte) error {
	if b == nil || b.spool == nil {
		return errUploadSpoolUnavailable
	}
	it, queued, err := b.queueAsync(s, epoch, seg, true)
	if err != nil {
		return err
	}
	if queued {
		return nil
	}
	err = b.appendBatch(ctx, s, epoch, [][]byte{seg})
	defer b.finishLive(it, err)
	if err != nil && !errors.Is(err, cell.ErrResourceDeleted) {
		b.errors.Add(1)
		b.deferred.Add(1)
		return nil
	}
	if remErr := b.spool.Remove(it.spoolID); remErr != nil {
		b.spoolErrors.Add(1)
	}
	if err == nil {
		b.batches.Add(1)
		b.segments.Add(1)
	}
	return err
}

// EnqueueWait submits a segment and blocks until the covering batch is durable.
// This preserves RPO=0 while batching concurrent writers into one upload.
func (b *Batcher) EnqueueWait(ctx context.Context, s cell.Scope, epoch uint64, seg []byte) error {
	done := make(chan error, 1)
	sh := b.shardFor(s)
	select {
	case sh.ch <- item{scope: s, epoch: epoch, seg: seg, done: done}:
	default:
		// Queue full: upload synchronously (backpressure).
		err := b.appendBatch(ctx, s, epoch, [][]byte{seg})
		if err != nil {
			b.errors.Add(1)
			return err
		}
		b.batches.Add(1)
		b.segments.Add(1)
		return nil
	}
	// Ask the loop to flush now; coalesces under concurrency, immediate when idle.
	select {
	case sh.wake <- struct{}{}:
	default:
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// EnqueueBatchWait submits pre-grouped segments as one upload item and blocks
// until that item's covering upload is durable. It lets a snapshot stream many
// parts into a few objects instead of one commit per 8MiB part (ADR-272).
func (b *Batcher) EnqueueBatchWait(ctx context.Context, s cell.Scope, epoch uint64, segs [][]byte) error {
	if len(segs) == 0 {
		return nil
	}
	if len(segs) == 1 {
		return b.EnqueueWait(ctx, s, epoch, segs[0])
	}
	done := make(chan error, 1)
	sh := b.shardFor(s)
	select {
	case sh.ch <- item{scope: s, epoch: epoch, segs: segs, done: done}:
	default:
		// Queue full: upload synchronously (backpressure).
		err := b.appendBatch(ctx, s, epoch, segs)
		if err != nil {
			b.errors.Add(1)
			return err
		}
		b.batches.Add(1)
		b.segments.Add(uint64(len(segs)))
		return nil
	}
	select {
	case sh.wake <- struct{}{}:
	default:
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Enqueue submits a segment for batched upload. With a spool attached the
// segment is persisted first, so a failure or a restart defers it instead of
// losing it (ADR-143).
func (b *Batcher) Enqueue(ctx context.Context, s cell.Scope, epoch uint64, seg []byte) {
	started := time.Now()
	synchronous := false
	b.enqueueCalls.Add(1)
	defer func() {
		b.enqueueNanos.Add(uint64(time.Since(started).Nanoseconds()))
		if elapsed := time.Since(started); elapsed >= 50*time.Millisecond && b.log != nil {
			b.log.Info("slow upload enqueue", "scope", s.String(), "epoch", epoch, "synchronous", synchronous, "elapsed_ms", float64(elapsed)/float64(time.Millisecond))
		}
	}()
	it, queued, _ := b.queueAsync(s, epoch, seg, false)
	if queued {
		return
	}
	synchronous = true
	b.syncFallbacks.Add(1)
	fallbackStart := time.Now()
	defer func() { b.syncFallbackNanos.Add(uint64(time.Since(fallbackStart).Nanoseconds())) }()
	err := b.appendBatch(ctx, s, epoch, [][]byte{seg})
	defer b.finishLive(it, err)
	if err != nil {
		b.errors.Add(1)
		if it.spoolID != 0 {
			b.deferred.Add(1)
		} else {
			b.dropped.Add(1)
		}
		if b.log != nil {
			b.log.Warn("sync upload failed", "scope", s.String(), "epoch", epoch, "spooled", it.spoolID != 0, "err", err)
		}
		return
	}
	b.batches.Add(1)
	b.segments.Add(1)
	if it.spoolID != 0 {
		if err := b.spool.Remove(it.spoolID); err != nil {
			b.spoolErrors.Add(1)
		}
	}
}

// Publish the spool, register its queue owner, and enqueue as one operation
// relative to recovery snapshots. A synchronous fallback owns its item before
// releasing the lock.
func (b *Batcher) queueAsync(sc cell.Scope, epoch uint64, seg []byte, requireSpool bool) (item, bool, error) {
	it := item{scope: sc, epoch: epoch, seg: seg}
	if b.spool != nil {
		id, err := b.spool.appendFile(sc, epoch, [][]byte{seg})
		if err != nil {
			b.spoolErrors.Add(1)
			if requireSpool {
				return item{}, false, err
			}
			if b.log != nil {
				b.log.Warn("upload spool append failed", "scope", sc.String(), "epoch", epoch, "err", err)
			}
		}
		it.spoolID = id
	}
	b.spoolHoldMu.Lock()
	defer b.spoolHoldMu.Unlock()
	if it.spoolID != 0 {
		b.spool.publish(sc, it.spoolID, requireSpool)
	}
	b.liveSeq++
	live := &liveUpload{seq: b.liveSeq, done: make(chan struct{})}
	it.live = live
	live.it = it
	if b.live == nil {
		b.live = make(map[cell.Scope]map[*liveUpload]struct{})
	}
	if b.live[sc] == nil {
		b.live[sc] = make(map[*liveUpload]struct{})
	}
	b.live[sc][live] = struct{}{}
	if it.spoolID != 0 {
		if b.spoolHeld == nil {
			b.spoolHeld = make(map[uint64]chan struct{})
		}
		b.spoolHeld[it.spoolID] = live.done
	}
	select {
	case b.shardFor(sc).ch <- it:
		return it, true, nil
	default:
		live.started = true
		return it, false, nil
	}
}

func (b *Batcher) finishLive(it item, err error) {
	if it.live == nil {
		return
	}
	b.spoolHoldMu.Lock()
	defer b.spoolHoldMu.Unlock()
	if err != nil && !errors.Is(err, cell.ErrResourceDeleted) && it.spoolID == 0 {
		// A best-effort async write can lack a local spool. Once its upload
		// fails, a later empty queue cannot prove this process's recovery cut.
		if b.unproven == nil {
			b.unproven = make(map[cell.Scope]error)
		}
		b.unproven[it.scope] = err
	}
	delete(b.live[it.scope], it.live)
	if len(b.live[it.scope]) == 0 {
		delete(b.live, it.scope)
	}
	delete(b.spoolHeld, it.spoolID)
	it.live.err = err
	close(it.live.done)
}

// FlushLocalOnly proves preceding writes whose only ACK was the owner spool.
// The ordinary async copy of a follower-acknowledged write needs no such wait.
func (b *Batcher) FlushLocalOnly(ctx context.Context, sc cell.Scope) error {
	if b == nil || b.spool == nil {
		return nil
	}
	b.spool.mu.Lock()
	pending := b.spool.localOnly[sc] > 0
	err := b.spool.scopeErrorLocked(sc)
	b.spool.mu.Unlock()
	if err != nil {
		return err
	}
	if pending {
		return b.FlushScope(ctx, sc)
	}
	return nil
}

// FlushScope proves the async uploads already accepted for one cell. Queued
// work may be claimed here; an in-flight worker or replay owns its item until
// completion. Failed durable uploads are retried from their on-disk payload.
func (b *Batcher) FlushScope(ctx context.Context, sc cell.Scope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.spoolHoldMu.Lock()
	if err := b.unproven[sc]; err != nil {
		b.spoolHoldMu.Unlock()
		return fmt.Errorf("upload: prior unspooled upload for %s is unproven: %w", sc.String(), err)
	}
	var ids []uint64
	var err error
	if b.spool != nil {
		ids, err = b.spool.scopeIDs(sc)
	}
	items := make([]item, 0, len(b.live[sc]))
	for live := range b.live[sc] {
		items = append(items, live.it)
	}
	b.spoolHoldMu.Unlock()
	if err != nil {
		return err
	}
	sort.Slice(items, func(i, j int) bool { return items[i].live.seq < items[j].live.seq })
	// Use the regular bounded batch limits even when a shard has been stalled.
	for start := 0; start < len(items); {
		end, size := start, 0
		for end < len(items) && end-start < b.maxSegments && size < b.maxBytes {
			size += itemBytes(items[end])
			end++
		}
		if err := b.flushGroups(ctx, ctx, items[start:end]); err != nil {
			return err
		}
		for _, it := range items[start:end] {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-it.live.done:
			}
			if it.spoolID == 0 && it.live.err != nil {
				return it.live.err
			}
		}
		start = end
	}
	for _, id := range ids {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			done, owned := b.claimReplay(id)
			if done == nil {
				break
			}
			if !owned {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-done:
				}
				continue
			}
			err := b.replayID(ctx, id, sc)
			b.finishReplay(id, done)
			if err != nil {
				return err
			}
			break
		}
	}
	return ctx.Err()
}

func (b *Batcher) replayID(ctx context.Context, id uint64, sc cell.Scope) error {
	data, err := os.ReadFile(b.spool.path(id))
	if err != nil {
		return err
	}
	e, err := decodeSpoolEntry(data)
	if err != nil {
		return err
	}
	if e.ID != id || e.Scope != sc {
		return fmt.Errorf("upload: invalid identity for spool %d", id)
	}
	return b.replayEntry(ctx, e)
}

// Flush pushes a barrier through every shard, so all segments accepted before
// the call are flushed (or spooled on failure), then performs a synchronous
// replay of the durable spool. It is used by graceful shutdown: owners are
// released only after every acknowledged async upload has reached the bucket.
func (b *Batcher) Flush(ctx context.Context) error {
	for _, sh := range b.shards {
		done := make(chan struct{})
		select {
		case sh.ch <- item{barrier: done}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if b.spool != nil {
		b.replayOnce(ctx)
		if n := b.spool.Count(); n != 0 {
			return fmt.Errorf("upload: %d spooled segment(s) still unproven", n)
		}
	}
	return nil
}

// ReplaySpool synchronously proves existing spool entries before activation.
// It can be called before Start, when no producer or background replay exists.
// A failure leaves unresolved entries on disk and must prevent startup recovery.
func (b *Batcher) ReplaySpool(ctx context.Context) error {
	if b.spool == nil {
		return ctx.Err()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		before := b.spool.Count()
		entries, err := b.spool.load(512, true)
		if err != nil {
			return err
		}
		if len(entries) == 0 && before == 0 {
			return nil
		}
		b.replayEntries(ctx, entries)
		if remaining := b.spool.Count(); remaining >= before {
			return fmt.Errorf("upload: %d spooled segment(s) still unproven", remaining)
		}
	}
}

// Stop flushes and waits for the loop to finish.
func (b *Batcher) Stop() {
	b.closeOnce.Do(func() {})
	// The loops exit on ctx cancellation; callers pass a cancellable ctx.
	for _, sh := range b.shards {
		<-sh.done
	}
}

// Stats returns batcher counters.
func (b *Batcher) Stats() map[string]uint64 {
	st := map[string]uint64{
		"enqueue_calls":     b.enqueueCalls.Load(),
		"enqueue_us":        b.enqueueNanos.Load() / 1000,
		"sync_fallbacks":    b.syncFallbacks.Load(),
		"sync_fallback_us":  b.syncFallbackNanos.Load() / 1000,
		"batches":           b.batches.Load(),
		"segments":          b.segments.Load(),
		"errors":            b.errors.Load(),
		"dropped":           b.dropped.Load(),
		"deferred":          b.deferred.Load(),
		"replayed":          b.replayed.Load(),
		"discarded_deleted": b.discarded.Load(),
	}
	if b.spool != nil {
		st["spool"] = uint64(b.spool.Count())
		st["spool_errors"] = b.spoolErrors.Load()
		st["spool_corrupt"] = b.spool.Corrupt()
		ss := b.spool.Stats()
		st["spool_file_syncs"] = uint64(ss["file_syncs"])
		st["spool_dir_syncs"] = uint64(ss["dir_syncs"])
		st["spool_sync_us"] = uint64(ss["sync_us"] + ss["rename_us"])
		for _, key := range []string{"append_calls", "append_us", "lock_wait_us", "encode_us", "write_us", "dir_sync_us"} {
			st["spool_"+key] = uint64(ss[key])
		}
	}
	return st
}

func itoa(u uint64) string {
	if u == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	return string(buf[i:])
}

// Native sinks partition arrival-order queues into contiguous immutable files.
// Other sinks retain the generic batch interface (e.g. injected test sinks).
func (b *Batcher) appendBatch(ctx context.Context, s cell.Scope, epoch uint64, segments [][]byte) error {
	if sink, ok := b.sink.(interface {
		UploadBatch(context.Context, cell.Scope, uint64, [][]byte) error
	}); ok {
		if err := sink.UploadBatch(ctx, s, epoch, segments); err != nil {
			return err
		}
		b.noteDurable(s, epoch)
		return nil
	}
	if _, _, err := b.sink.AppendBatch(ctx, s, epoch, segments); err != nil {
		return err
	}
	b.noteDurable(s, epoch)
	return nil
}
