// Package sqlcapture converts committed SQLite WAL transactions into LTX and
// gates SQL completion on fleet durability.
package sqlcapture

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/ltx"
	"cellhive/internal/wal"
)

// Committer proves one LTX segment durable.
type Committer interface {
	Commit(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte) error
}

// SnapshotFileCommitter publishes a complete snapshot as one immutable LTX
// object after the capture has streamed every part to a local temporary file.
// Implementations must not expose the destination until the call succeeds.
type SnapshotFileCommitter interface {
	CommitSnapshotFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64) error
}

// NativeFileCommitter publishes a complete native incremental without a
// buffered-segment transport limit. It preserves the indivisible TXID range.
type NativeFileCommitter interface {
	CommitNativeFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64) error
}

// ErrSnapshotTooLarge reports that a full-page snapshot image exceeds
// Capture.SnapshotMaxBytes. No part is committed when it is returned, so the
// existing durable chain is untouched.
var ErrSnapshotTooLarge = cellstore.ErrSnapshotTooLarge

// Stats summarizes capture batching.
type Stats struct {
	CaptureBatches uint64
	Transactions   uint64
	Frames         uint64
	Pages          uint64
	DurableTxID    uint64
	WALBytesRead   uint64
	LTXBinaryBytes uint64
	Snapshots      uint64
	SnapshotTxID   uint64 // label of the latest fully committed snapshot
	BatchDurations []time.Duration
}

const (
	// maxCaptureTransactions bounds one LTX chunk. Larger chunks amortize a
	// single in-flight RTT (throughput ~= chunk/RTT); last-write-per-page
	// deduplication keeps hot-page chunks small. The native encoded size
	// bound limits wide-write chunks, except an indivisible large transaction.
	maxCaptureTransactions = 512
	maxCapturePayloadBytes = 1 << 20
	captureGroupCommitWait = 2 * time.Millisecond
	// capturePipeline is how many chunks may be in flight to the owner at once.
	capturePipeline = 4
)

// Capture polls a cell WAL, emits real WAL-page LTX segments, and advances a
// durability barrier only after Committer confirms fleet durability.
type Capture struct {
	native     *NativeCapture
	nativeInit func(context.Context) (*NativeCapture, error)
	// pollMu coordinates only the local copy boundary, never snapshot upload.
	pollMu       sync.Mutex
	baselineCuts []uint64

	backgroundMu     sync.Mutex
	backgroundWG     sync.WaitGroup
	backgroundClosed bool
	backgroundCtx    context.Context
	backgroundCancel context.CancelFunc

	cell             *cellstore.Cell
	scope            cell.Scope
	epoch            uint64
	cursor           *wal.Cursor
	baselineWALBytes uint64
	nextTxID         uint64
	committer        Committer
	barrier          *barrier
	notify           chan struct{}
	done             chan struct{}
	// onImageReady releases detached-image boundary coordination before upload.
	// It is local synchronization, never an object-store marker callback.
	onImageReady func(ctx context.Context, label uint64) error

	// GroupCommitWait and PipelineThreshold are tunable (0 = package defaults).
	// They are set before Start.
	GroupCommitWait   time.Duration
	PipelineThreshold time.Duration

	// inflight pipelines commit chunks in txid order. The barrier advances only
	// through contiguous acks, preserving RPO=0 and ordering.
	inflight []chunkFuture
	// pipeline is the in-flight cap. It starts at 1 (serial) and switches once,
	// stickily, to capturePipeline when a commit is seen to take a round trip.
	// The stickiness keeps the owner's ordering baseline monotonic: mixing
	// serial and pipelined commits after a switch would leave the baseline
	// behind.
	pipeline int
	// committed reports the writer's highest committed ticket. After a
	// checkpoint snapshot the barrier advances to the watermark, because the
	// snapshot reflects every commit at that moment even if the WAL frame was
	// truncated before the capture saw it as a delta.
	committed func() uint64
	// autoCheckpointBytes truncates the WAL once it grows past this size. 0
	// disables it. It requires a checkpointer hook so the truncate and the
	// watermark read happen while the writer is paused.
	autoCheckpointBytes int64
	// checkpointer pauses the writer, runs a TRUNCATE checkpoint, returns the
	// writer's committed ticket, and resumes.
	checkpointer func(ctx context.Context) (uint64, error)

	// SnapshotMaxBytes rejects a full-page snapshot whose image exceeds this
	// many bytes with ErrSnapshotTooLarge (0 = unlimited). Captures are streamed
	// part by part, so the budget bounds the image, not the RSS; it lets a
	// deployment fail closed instead of durably committing a snapshot larger
	// than the storage/restore path allows. It applies to every snapshot path:
	// a checkpoint-triggered rebaseline over budget fails the capture loop
	// rather than silently skipping the snapshot.
	SnapshotMaxBytes int64
	// SnapshotPartBytes bounds the raw-page read buffer, not an encoded file (0 = 8MiB,
	// ltx.DefaultSnapshotPartBytes).
	SnapshotPartBytes int

	statsMu sync.Mutex
	stats   Stats
}

type chunkFuture struct {
	start   uint64
	end     uint64
	started time.Time
	ch      <-chan error
}

// New creates a capture loop and consumes the current WAL as its baseline.
func New(db *cellstore.Cell, scope cell.Scope, epoch, baselineTxID uint64, committer Committer) (*Capture, error) {
	if db == nil || committer == nil {
		return nil, fmt.Errorf("sqlcapture: cell and committer are required")
	}
	cursor := wal.NewCursor()
	if _, err := cursor.Poll(db.WALPath()); err != nil && !errors.Is(err, wal.ErrNoWAL) {
		return nil, fmt.Errorf("sqlcapture: baseline WAL poll: %w", err)
	}
	backgroundCtx, backgroundCancel := context.WithCancel(context.Background())

	return &Capture{
		backgroundCtx: backgroundCtx, backgroundCancel: backgroundCancel,
		cell: db, scope: scope, epoch: epoch, cursor: cursor, baselineWALBytes: cursor.BytesRead(),
		nextTxID: baselineTxID, committer: committer,
		barrier: newBarrier(baselineTxID), notify: make(chan struct{}, 1),
		done: make(chan struct{}),
	}, nil
}

// Start runs capture until ctx is cancelled or a fatal error. Call Snapshot
// once, before any writer starts, to establish a baseline for restores.
func (c *Capture) Start(ctx context.Context) {
	if c.native != nil {
		go c.nativeLoop(ctx)
		return
	}
	go c.loop(ctx)
}

// Notify asks the loop to poll promptly after a SQL commit.
func (c *Capture) Notify() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

// RequestBaseline uploads an independent fixed image without stopping WAL
// capture. It does not reset the cursor or advance the write durability barrier:
// callers must already have a recoverable chain (for example a native continuation).
// A failed optional baseline leaves that chain intact. The returned label belongs
// to the copied image, never to the later live database.
func (c *Capture) RequestBaseline(ctx context.Context) (uint64, error) {
	c.backgroundMu.Lock()
	if c.backgroundClosed {
		c.backgroundMu.Unlock()
		return 0, context.Canceled
	}
	c.backgroundWG.Add(1)
	c.backgroundMu.Unlock()
	defer c.backgroundWG.Done()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.backgroundCtx, cancel)
	defer func() { stop(); cancel() }()

	c.pollMu.Lock()
	locked := true
	defer func() {
		if locked {
			c.pollMu.Unlock()
		}
	}()
	boundary := func(ctx context.Context, label uint64) error {
		c.baselineCuts = append(c.baselineCuts, label)
		locked = false
		c.pollMu.Unlock()
		return nil
	}
	shadow := &Capture{cell: c.cell, scope: c.scope, epoch: c.epoch, committer: c.committer,
		cursor: wal.NewCursor(), barrier: newBarrier(0), onImageReady: boundary,
		SnapshotMaxBytes: c.SnapshotMaxBytes, SnapshotPartBytes: c.SnapshotPartBytes}
	err := shadow.emitSnapshotStream(ctx, snapshotModeDetached, 0)
	if err != nil {
		return 0, err
	}
	c.statsMu.Lock()
	c.stats.Snapshots++
	if shadow.nextTxID > c.stats.SnapshotTxID {
		c.stats.SnapshotTxID = shadow.nextTxID
	}
	c.stats.LTXBinaryBytes += shadow.stats.LTXBinaryBytes
	c.statsMu.Unlock()
	return shadow.nextTxID, nil
}

// Wait blocks until a covering LTX segment is fleet-durable.
func (c *Capture) Wait(ctx context.Context, txid uint64) error {
	if c.native != nil {
		return errors.New("sqlcapture: native progress requires an activation ticket")
	}
	return c.barrier.wait(ctx, txid)
}

// WaitTicket returns persistent progress only after the activation-scoped
// request is covered. TicketTXID is the temporary legacy adapter; the caller
// never sees or equates the ticket serial with the persistent coordinate.
func (c *Capture) WaitTicket(ctx context.Context, ticket cellstore.CaptureTicket) (cell.LTXPosition, error) {
	if c.native != nil {
		c.Notify()
		return c.native.Wait(ctx, ticket)
	}
	txid, err := c.cell.TicketTXID(ticket)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	c.Notify()
	if err := c.Wait(ctx, txid); err != nil {
		return cell.LTXPosition{}, err
	}
	return cell.LTXPosition{Epoch: c.epoch, TXID: txid}, nil
}

// Stats returns a capture snapshot.
func (c *Capture) Stats() Stats {
	if c.native != nil {
		return Stats{DurableTxID: c.native.Position().TXID}
	}
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	stats := c.stats
	stats.BatchDurations = append([]time.Duration(nil), c.stats.BatchDurations...)
	stats.WALBytesRead = c.cursor.BytesRead() - c.baselineWALBytes
	stats.DurableTxID = c.barrier.durable()
	return stats
}

func (c *Capture) Done() <-chan struct{} { return c.done }

// Err reports a terminal capture failure as soon as durability waiters see it.
// Done closes later, after cursor and background-image cleanup have finished.
func (c *Capture) Err() error {
	c.barrier.mu.Lock()
	defer c.barrier.mu.Unlock()
	return c.barrier.fatal
}

func (c *Capture) loop(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer close(c.done)
	defer func() {
		// A failed poll also cancels outstanding commits, even when the caller
		// context remains live. Done proves completion, not just cancellation.
		cancel()
		c.backgroundMu.Lock()
		c.backgroundClosed = true
		c.backgroundCancel()
		c.backgroundMu.Unlock()
		for _, future := range c.inflight {
			<-future.ch
		}
		c.inflight = nil
		c.backgroundWG.Wait()
	}()
	defer c.cursor.Close()
	// The idle poll cadence follows the group-commit window, otherwise a fixed
	// 1ms ticker drains the WAL before the window can coalesce and the window
	// knob has no effect.
	interval := c.GroupCommitWait
	if interval <= 0 {
		interval = captureGroupCommitWait
	}
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			c.barrier.fail(ctx.Err())
			return
		case <-c.notify:
			wg := c.GroupCommitWait
			if wg <= 0 {
				wg = captureGroupCommitWait
			}
			if err := waitGroupCommit(ctx, c.notify, wg); err != nil {
				c.barrier.fail(err)
				return
			}
		case <-ticker.C:
		}
		if err := c.poll(ctx); err != nil {
			c.barrier.fail(err)
			return
		}
	}
}

func waitGroupCommit(ctx context.Context, notify <-chan struct{}, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
			// Coalesce notifications while retaining the original deadline.
		case <-timer.C:
			return nil
		}
	}
}

func (c *Capture) poll(ctx context.Context) error {
	c.pollMu.Lock()
	defer c.pollMu.Unlock()
	// Always advance the barrier through completed chunks first. An ack that
	// arrived after the previous post-dispatch drain must not be stranded just
	// because this poll found no new WAL transactions.
	if err := c.drain(ctx, false); err != nil {
		return err
	}
	result, err := c.cursor.Poll(c.cell.WALPath())
	if errors.Is(err, wal.ErrNoWAL) {
		return nil
	}
	if errors.Is(err, wal.ErrChecksum) {
		// A frame can be observed between SQLite's header and page writes. Do
		// not turn a torn tail into committed data and do not kill the capture
		// loop: the next Notify/poll retries once the write completes.
		return nil
	}
	if err != nil {
		return fmt.Errorf("sqlcapture: WAL poll: %w", err)
	}
	if result.Checkpoint {
		// The WAL was checkpointed/truncated, so the delta chain is broken.
		// Emit a full-page snapshot (after draining in-flight chunks) and keep
		// going; the cursor already re-baselined to the new WAL generation.
		if err := c.rebaseline(ctx); err != nil {
			return err
		}
		return nil
	}
	if len(result.Transactions) == 0 {
		return nil
	}
	txs := make([]ltx.WALTransaction, 0, len(result.Transactions))
	for _, transaction := range result.Transactions {
		out := ltx.WALTransaction{Frames: make([]ltx.WALFrame, 0, len(transaction.Frames))}
		for _, frame := range transaction.Frames {
			out.Frames = append(out.Frames, ltx.WALFrame{PageNo: frame.PageNo, DBSize: frame.DBSize, Data: frame.Data})
		}
		txs = append(txs, out)
	}
	// A detached baseline is useful on its own only if no delta straddles it.
	var chunks [][]ltx.WALTransaction
	start := c.nextTxID
	for _, cut := range c.baselineCuts {
		if cut <= start || cut > start+uint64(len(txs)) {
			continue
		}
		n := int(cut - start)
		chunks = append(chunks, chunkTransactions(result.Header.PageSize, txs[:n])...)
		txs, start = txs[n:], cut
	}
	chunks = append(chunks, chunkTransactions(result.Header.PageSize, txs)...)
	walOffset := result.WALOffset
	for _, chunk := range chunks {
		var walSize int64
		for _, tx := range chunk {
			walSize += int64(len(tx.Frames)) * (24 + int64(result.Header.PageSize))
		}
		commit, pages, err := ltx.PageMapFromTransactions(result.Header.PageSize, chunk)
		if err != nil {
			return fmt.Errorf("sqlcapture: build page map: %w", err)
		}

		startTxID := c.nextTxID + 1
		endTxID := c.nextTxID + uint64(len(chunk))
		segment, err := ltx.EncodeNativePages(ltx.NativeHeader{
			PageSize: result.Header.PageSize, Commit: commit,
			MinTXID: startTxID, MaxTXID: endTxID, Timestamp: time.Now().UnixMilli(),
			WALOffset: walOffset, WALSize: walSize, WALSalt1: result.Header.Salt1, WALSalt2: result.Header.Salt2,
		}, pages)
		if err != nil {
			return fmt.Errorf("sqlcapture: encode native delta: %w", err)
		}
		walOffset += walSize
		started := time.Now()

		// Bound in-flight chunks: block on the head before dispatching another.
		if len(c.inflight) >= c.pipeline {
			if err := c.drain(ctx, true); err != nil {
				return err
			}
		}
		if ac, ok := c.committer.(AsyncCommitter); ok && c.pipeline > 1 {
			// A freshly created owner queue needs only the unacknowledged
			// prefix, including after the previous queue expired while idle.
			base := startTxID
			if len(c.inflight) > 0 {
				base = c.inflight[0].start
			}
			c.inflight = append(c.inflight, chunkFuture{start: startTxID, end: endTxID, started: time.Now(), ch: ac.CommitAsync(ctx, c.scope, c.epoch, segment, base)})
		} else if err := c.committer.Commit(ctx, c.scope, c.epoch, segment); err != nil {
			return fmt.Errorf("sqlcapture: fleet commit %d-%d: %w", startTxID, endTxID, err)
		} else {
			c.adaptPipeline(time.Since(started))
			c.barrier.advance(endTxID)
		}

		chunkFrames := 0
		for _, transaction := range chunk {
			chunkFrames += len(transaction.Frames)
		}
		c.nextTxID = endTxID
		c.statsMu.Lock()
		c.stats.CaptureBatches++
		c.stats.Transactions += uint64(len(chunk))
		c.stats.Frames += uint64(chunkFrames)
		c.stats.Pages += uint64(len(pages))
		c.stats.LTXBinaryBytes += uint64(len(segment))
		c.stats.BatchDurations = append(c.stats.BatchDurations, time.Since(started))
		c.statsMu.Unlock()

		if err := c.drain(ctx, false); err != nil {
			return err
		}
	}
	kept := c.baselineCuts[:0]
	for _, cut := range c.baselineCuts {
		if cut > c.nextTxID {
			kept = append(kept, cut)
		}
	}
	c.baselineCuts = kept
	if err := c.maybeAutoCheckpoint(ctx); err != nil {
		return err
	}
	return nil
}

// maybeAutoCheckpoint safely truncates the WAL once it grows past the threshold.
//
// Correctness: the writer is paused across the TRUNCATE and the watermark read,
// so the checkpoint backfills every commit and W0 covers them; the database
// file is then stable until the next checkpoint, so reading it yields a
// consistent snapshot whose page numbers match later deltas. Commits after the
// resume land in the fresh WAL and become deltas with txid > W0, so no ticket
// is released before a durable proof covers it.
func (c *Capture) maybeAutoCheckpoint(ctx context.Context) error {
	if c.autoCheckpointBytes <= 0 || c.checkpointer == nil || len(c.inflight) > 0 {
		return nil
	}
	info, err := os.Stat(c.cell.WALPath())
	if err != nil || info.Size() < c.autoCheckpointBytes {
		return nil
	}
	w0, err := c.checkpointer(ctx)
	if err != nil {
		return nil // busy: retry on a later poll
	}
	w := c.nextTxID
	if w0 > w {
		w = w0
	}
	return c.emitSnapshot(ctx, w)
}

// adaptPipeline widens the in-flight cap when commits take a round trip and
// narrows it when they are local, so a fast link keeps the serial path while a
// high-RTT link overlaps.
func (c *Capture) adaptPipeline(latency time.Duration) {
	if c.pipeline > 1 {
		return // sticky: never mix modes once pipelined
	}
	thr := c.PipelineThreshold
	if thr <= 0 {
		thr = 8 * time.Millisecond
	}
	if latency >= thr {
		c.pipeline = capturePipeline
	}
}

// SetCommittedWatermark wires the writer's committed-ticket accessor so a
// checkpoint snapshot can release tickets whose WAL frames were truncated
// before the capture consumed them.
func (c *Capture) SetCommittedWatermark(f func() uint64) { c.committed = f }

// CommittedTicket reports the writer's committed ticket currently surfaced to
// the checkpoint watermark (0 when no accessor is wired).
func (c *Capture) CommittedTicket() uint64 {
	if c.committed == nil {
		return 0
	}
	return c.committed()
}

// SetCheckpointer wires the safe TRUNCATE hook: it must pause the writer, run
// the checkpoint, read the committed ticket, and resume.
func (c *Capture) SetCheckpointer(f func(ctx context.Context) (uint64, error)) { c.checkpointer = f }

// SetAutoCheckpoint enables (n>0) or disables (n<=0) automatic WAL truncation
// once the WAL grows past n bytes. It needs a checkpointer hook.
func (c *Capture) SetAutoCheckpoint(n int64) { c.autoCheckpointBytes = n }

// snapshotMode selects how a streamed snapshot obtains its page image.
type snapshotMode int

const (
	// snapshotModeCheckpoint checkpoints under the cell write mutex and labels
	// the snapshot with the cell's committed txid (the capture's startup path).
	snapshotModeCheckpoint snapshotMode = iota
	// snapshotModePages streams an image the caller already checkpointed (with
	// the writer paused) and labels it with the capture's watermark.
	snapshotModePages
	snapshotModeDetached
)

// Snapshot checkpoints the database (backfilling WAL frames) and streams a full
// snapshot. The checkpoint, watermark read and page image are taken under the
// cell write mutex, so a commit cannot land between them and release a ticket
// whose pages are absent from the image. Pages are read in bounded chunks and
// encoded into one native file. A byte-only committer still buffers that file.
func (c *Capture) Snapshot(ctx context.Context) error {
	if c.native != nil {
		return c.native.Poll(ctx)
	}
	return c.emitSnapshotStream(ctx, snapshotModeCheckpoint, 0)
}

// Checkpoint forces a WAL truncate checkpoint. The capture loop then emits a
// full-page snapshot on its next poll, so the truncated WAL has a durable
// baseline to restore from. Callers must not run it while writes are in flight.
func (c *Capture) Checkpoint(ctx context.Context) error {
	// Keep TRUNCATE outside the cursor's Stat/read boundary.
	c.pollMu.Lock()
	defer c.pollMu.Unlock()
	return c.cell.Checkpoint(ctx)
}

// maxWatermark returns the highest txid a snapshot at this instant may claim:
// the capture's own position or the writer's committed ticket.
func (c *Capture) maxWatermark() uint64 {
	watermark := c.nextTxID
	if c.committed != nil {
		if w := c.committed(); w > watermark {
			watermark = w
		}
	}
	return watermark
}

// rebaseline emits a baseline snapshot after making the database file reflect
// every commit up to the snapshot's watermark. When a checkpointer is wired it
// pauses the writer and truncates the WAL (backfilling all committed frames)
// before reading pages, so the image and the watermark cannot diverge; this is
// the safe path for a checkpoint detected mid-capture. Without a checkpointer it
// falls back to reading the database file at the writer's committed watermark.
func (c *Capture) rebaseline(ctx context.Context) error {
	if c.checkpointer == nil {
		return c.emitSnapshot(ctx, c.maxWatermark())
	}
	if err := c.drain(ctx, true); err != nil {
		return err
	}
	w0, err := c.checkpointer(ctx)
	if err != nil {
		return fmt.Errorf("sqlcapture: rebaseline checkpoint: %w", err)
	}
	w := c.nextTxID
	if w0 > w {
		w = w0
	}
	return c.emitSnapshot(ctx, w)
}

// emitSnapshot drains in-flight chunks, streams a full-page KindSnapshot at the
// given watermark, and waits for it to be durable. The caller must ensure the
// database file reflects every commit up to watermark (checkpoint/backfill);
// the snapshot consumes no txid, so the delta sequence continues unchanged.
func (c *Capture) emitSnapshot(ctx context.Context, watermark uint64) error {
	if err := c.drain(ctx, true); err != nil {
		return err
	}
	return c.emitSnapshotStream(ctx, snapshotModePages, watermark)
}

// emitSnapshotStream streams page callbacks into one complete native LTX file.
// File committers use a local spool; byte-only committers buffer that one file.
func (c *Capture) emitSnapshotStream(ctx context.Context, mode snapshotMode, watermark uint64) error {
	partBytes := c.SnapshotPartBytes
	if partBytes <= 0 {
		partBytes = ltx.DefaultSnapshotPartBytes
	}
	if max := c.SnapshotMaxBytes; max > 0 {
		// The database file is a lower bound for the image (a checkpoint can
		// only grow it), so fail before the checkpoint or any page read when it
		// already exceeds the budget.
		if info, err := os.Stat(c.cell.Path); err == nil && info.Size() > max {
			return fmt.Errorf("%w: database %d bytes, budget %d", ErrSnapshotTooLarge, info.Size(), max)
		}
	}
	fileCommitter, fileMode := c.committer.(SnapshotFileCommitter)
	var snapshotBuffer bytes.Buffer
	var snapshotFile *os.File
	var snapshotWriter *bufio.Writer
	var snapshotEncoder *ltx.NativeEncoder
	var snapshotFilePath string
	if fileMode {
		var ferr error
		snapshotFile, ferr = os.CreateTemp("", "cellhive-snapshot-*.ltx")
		if ferr != nil {
			return fmt.Errorf("sqlcapture: create snapshot spool: %w", ferr)
		}
		snapshotFilePath = snapshotFile.Name()
		defer func() {
			_ = snapshotFile.Close()
			_ = os.Remove(snapshotFilePath)
		}()
	}
	var (
		label         = watermark
		snapshotBytes int
	)
	stream := func(partIndex, total int, wm uint64, pageSize, commit, firstPage uint32, pages [][]byte) error {
		if max := c.SnapshotMaxBytes; max > 0 {
			// Exact check: the image size is only known once the checkpoint and
			// the file header are read, still before the first part commits.
			if imageBytes := int64(commit) * int64(pageSize); imageBytes > max {
				return fmt.Errorf("%w: image %d bytes, budget %d", ErrSnapshotTooLarge, imageBytes, max)
			}
		}
		if (mode == snapshotModeCheckpoint || mode == snapshotModeDetached) && partIndex == 0 {
			label = wm
			if c.onImageReady != nil {
				if err := c.onImageReady(ctx, label); err != nil {
					return fmt.Errorf("sqlcapture: snapshot image boundary: %w", err)
				}
			}
		}

		nativeMin := uint64(1)
		nativeMax := label
		if nativeMax < nativeMin {
			nativeMax = nativeMin
		}
		if snapshotEncoder == nil {
			h := ltx.NativeHeader{PageSize: pageSize, Commit: commit, MinTXID: nativeMin, MaxTXID: nativeMax, Timestamp: time.Now().UnixMilli()}
			var err error
			if fileMode {
				snapshotWriter = bufio.NewWriterSize(snapshotFile, 256<<10)
				snapshotEncoder, err = ltx.NewNativeEncoder(snapshotWriter, h)
			} else {
				snapshotEncoder, err = ltx.NewNativeEncoder(&snapshotBuffer, h)
			}
			if err != nil {
				return err
			}
		}
		for i, data := range pages {
			pg := firstPage + uint32(i)
			if pg == uint32(0x40000000)/pageSize+1 {
				continue // SQLite locking page is never part of a native LTX snapshot.
			}
			if err := snapshotEncoder.WritePage(ltx.WALPage{PageNo: pg, Data: data}); err != nil {
				return err
			}
		}
		return nil
	}

	if mode == snapshotModePages && c.onImageReady != nil {
		if herr := c.onImageReady(ctx, label); herr != nil {
			return fmt.Errorf("sqlcapture: baseline image boundary: %w", herr)
		}
	}
	var err error
	if mode == snapshotModeDetached {
		var wm uint64
		wm, _, _, err = c.cell.SnapshotDetached(ctx, partBytes, c.SnapshotMaxBytes, stream)
		if err == nil {
			label = wm
		}
	} else if mode == snapshotModeCheckpoint {
		var wm uint64
		wm, _, _, err = c.cell.SnapshotStream(ctx, partBytes, stream)
		if err == nil {
			label = wm
		}
	} else {
		_, _, _, err = c.cell.SnapshotStreamPages(ctx, partBytes, stream)
	}
	if err != nil {
		return err
	}
	if snapshotEncoder == nil {
		return fmt.Errorf("sqlcapture: snapshot contained no image")
	}
	if err := snapshotEncoder.Close(); err != nil {
		return err
	}
	snapshotBytes = int(snapshotEncoder.BytesWritten())
	if fileMode {
		if err := snapshotWriter.Flush(); err != nil {
			return err
		}
		if err := snapshotFile.Sync(); err != nil {
			return fmt.Errorf("sqlcapture: sync snapshot spool: %w", err)
		}
		if err := snapshotFile.Close(); err != nil {
			return fmt.Errorf("sqlcapture: close snapshot spool: %w", err)
		}
		if err := fileCommitter.CommitSnapshotFile(ctx, c.scope, c.epoch, label, snapshotFilePath, int64(snapshotBytes)); err != nil {
			return fmt.Errorf("sqlcapture: publish snapshot: %w", err)
		}
	} else {
		if err := c.committer.Commit(ctx, c.scope, c.epoch, snapshotBuffer.Bytes()); err != nil {
			return fmt.Errorf("sqlcapture: publish snapshot: %w", err)
		}
	}

	// The database file is now this snapshot's baseline; re-anchor the cursor so
	// later WAL frames become deltas with txid > watermark.
	c.cursor.Reset()
	c.nextTxID = label
	c.barrier.advance(label)
	c.statsMu.Lock()
	c.stats.Snapshots++
	c.stats.SnapshotTxID = label
	c.stats.LTXBinaryBytes += uint64(snapshotBytes)
	c.statsMu.Unlock()
	return nil
}

// drain advances the barrier through contiguous completed chunks. With block it
// waits for the head first (backpressure); otherwise it only consumes chunks
// that already finished, so an out-of-order ack never advances the barrier past
// an unproven chunk.
func (c *Capture) drain(ctx context.Context, block bool) error {
	for len(c.inflight) > 0 {
		head := c.inflight[0]
		var err error
		if block {
			select {
			case err = <-head.ch:
			case <-ctx.Done():
				return ctx.Err()
			}
			block = false
		} else {
			select {
			case err = <-head.ch:
			default:
				return nil
			}
		}
		// This result has been consumed, including on failure. Shutdown must
		// join only futures still outstanding, never read a result twice.
		c.inflight = c.inflight[1:]
		if err != nil {
			return fmt.Errorf("sqlcapture: fleet commit ending %d: %w", head.end, err)
		}
		c.adaptPipeline(time.Since(head.started))
		c.barrier.advance(head.end)
	}
	return nil
}

// chunkTransactions splits a poll into ordered chunks bounded by transaction
// count and a native encoded-file size bound (last write per page). In a
// hot-page workload the deduplicated size stays tiny, so the count bound
// dominates; the byte bound only fires for wide-write workloads.
func chunkTransactions(pageSize uint32, txs []ltx.WALTransaction) [][]ltx.WALTransaction {
	// Header, terminator, index terminator, index length, and trailer.
	const fixedBytes = ltx.NativeHeaderSize + 6 + 1 + 8 + 16
	// LZ4 worst-case block size, extended page header, and maximum index
	// varints (page number 5 bytes, offset and frame length 10 bytes each).
	perPageBytes := uint64(pageSize) + uint64(pageSize)/255 + 16 + 10 + 25
	var chunks [][]ltx.WALTransaction
	var current []ltx.WALTransaction
	seen := map[uint32]struct{}{}
	pages := 0
	flush := func() {
		if len(current) == 0 {
			return
		}
		chunks = append(chunks, current)
		current = nil
		seen = map[uint32]struct{}{}
		pages = 0
	}
	countNew := func(tx ltx.WALTransaction) int {
		n := 0
		for _, frame := range tx.Frames {
			if _, ok := seen[frame.PageNo]; !ok {
				seen[frame.PageNo] = struct{}{}
				n++
			}
		}
		return n
	}
	for _, transaction := range txs {
		newPages := countNew(transaction)
		if len(current) > 0 && (len(current) >= maxCaptureTransactions ||
			fixedBytes+uint64(pages+newPages)*perPageBytes > maxCapturePayloadBytes) {
			flush()
			newPages = countNew(transaction)
		}
		current = append(current, transaction)
		pages += newPages
	}
	flush()
	return chunks
}

type barrier struct {
	mu          sync.Mutex
	durableTxID uint64
	fatal       error
	waiters     map[uint64][]chan error
}

func newBarrier(durableTxID uint64) *barrier {
	return &barrier{durableTxID: durableTxID, waiters: make(map[uint64][]chan error)}
}

func (b *barrier) wait(ctx context.Context, txid uint64) error {
	b.mu.Lock()
	if txid <= b.durableTxID {
		b.mu.Unlock()
		return nil
	}
	if b.fatal != nil {
		err := b.fatal
		b.mu.Unlock()
		return err
	}
	ch := make(chan error, 1)
	b.waiters[txid] = append(b.waiters[txid], ch)
	b.mu.Unlock()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *barrier) advance(endTxID uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fatal != nil || endTxID <= b.durableTxID {
		return
	}
	b.durableTxID = endTxID
	for txid, waiters := range b.waiters {
		if txid > endTxID {
			continue
		}
		for _, waiter := range waiters {
			waiter <- nil
		}
		delete(b.waiters, txid)
	}
}

func (b *barrier) fail(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fatal != nil {
		return
	}
	b.fatal = err
	for txid, waiters := range b.waiters {
		for _, waiter := range waiters {
			waiter <- err
		}
		delete(b.waiters, txid)
	}
}

func (b *barrier) durable() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.durableTxID
}

// AdoptContinuation resets the pre-start cursor after a durable zero-page
// continuation and its local metadata update. No application writers may run
// until the manager releases its initialization gate.
func (c *Capture) AdoptContinuation(ctx context.Context) (uint64, error) {
	txid, err := c.cell.TxID(ctx)
	if err != nil {
		return 0, err
	}
	cursor := wal.NewCursor()
	if _, err := cursor.Poll(c.cell.WALPath()); err != nil && !errors.Is(err, wal.ErrNoWAL) {
		_ = cursor.Close()
		return 0, err
	}
	if c.cursor != nil {
		_ = c.cursor.Close()
	}
	c.cursor, c.baselineWALBytes, c.nextTxID = cursor, cursor.BytesRead(), txid
	c.barrier = newBarrier(txid)
	return txid, nil
}
