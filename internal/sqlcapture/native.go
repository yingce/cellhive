package sqlcapture

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/cellstore/commitproof"
	"cellhive/internal/ltx"
	"cellhive/internal/wal"
)

type nativePending struct {
	bytes             []byte
	path              string
	size              int64
	ceiling, position uint64
	cut               wal.Position
}

func nativePages(pages map[uint32][]byte) []ltx.WALPage {
	result := make([]ltx.WALPage, 0, len(pages))
	for page, data := range pages {
		result = append(result, ltx.WALPage{PageNo: page, Data: data})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].PageNo < result[j].PageNo })
	return result
}

// NativeCapture keeps activation tickets, physical WAL cuts and persistent LTX
// positions separate. One encoded group can cover many SQL commits/no-op tickets.
// It deliberately uses the existing synchronous durability contract (including
// configured upload-spool proof), not a second authority or async callback chain.
type NativeCapture struct {
	mu             sync.Mutex
	waitMu         sync.Mutex
	cell           *cellstore.Cell
	scope          cell.Scope
	epoch          uint64
	committer      Committer
	position       uint64
	cut            wal.Position
	pending        *nativePending
	provedPosition uint64
	provedCeiling  uint64 // guarded by mu, for idle scheduling only
	changed        chan struct{}
	ready          chan struct{}
	readyOnce      sync.Once
	closed         bool
	stopped        bool
}

func NewNative(ctx context.Context, c *cellstore.Cell, scope cell.Scope, epoch, recovered uint64, committer Committer) (*NativeCapture, error) {
	return newNative(ctx, c, scope, epoch, recovered, committer, 0)
}

func newNative(ctx context.Context, c *cellstore.Cell, scope cell.Scope, epoch, recovered uint64, committer Committer, maxSnapshot int64) (*NativeCapture, error) {
	if epoch == 0 || recovered == math.MaxUint64 || committer == nil {
		return nil, errors.New("sqlcapture: invalid native baseline")
	}
	n := &NativeCapture{cell: c, scope: scope, epoch: epoch, committer: committer, position: recovered, changed: make(chan struct{}), ready: make(chan struct{})}
	// Rebaselining an existing verified chain uses bounded file streaming even
	// when the recovered database has grown past the bootstrap snapshot limit.
	if _, streams := committer.(SnapshotFileCommitter); streams && recovered != 0 && c.RecoveryPosition().TXID == recovered {
		maxSnapshot = 0
	}
	if err := c.StartNativeCapture(ctx, cell.LTXPosition{Epoch: epoch, TXID: recovered}, func(ceiling uint64, stream func(cellstore.SnapshotPartFunc) error) error {
		file, err := os.CreateTemp(filepath.Dir(c.Path), ".native-baseline-*.ltx")
		if err != nil {
			return err
		}
		keep := false
		defer func() {
			_ = file.Close()
			if !keep {
				_ = os.Remove(file.Name())
			}
		}()
		writer := bufio.NewWriterSize(file, 256<<10)
		var encoder *ltx.NativeEncoder
		err = stream(func(part, total int, _ uint64, ps, commit, first uint32, pages [][]byte) error {
			if maxSnapshot > 0 && int64(ps)*int64(commit) > maxSnapshot {
				return fmt.Errorf("%w: native image exceeds %d", ErrSnapshotTooLarge, maxSnapshot)
			}
			if encoder == nil {
				var err error
				encoder, err = ltx.NewNativeEncoder(writer, ltx.NativeHeader{PageSize: ps, Commit: commit, MinTXID: 1, MaxTXID: recovered + 1, Timestamp: time.Now().UnixMilli()})
				if err != nil {
					return err
				}
			}
			for i, page := range pages {
				number := first + uint32(i)
				if number == uint32(0x40000000)/ps+1 {
					continue
				}
				if err := encoder.WritePage(ltx.WALPage{PageNo: number, Data: page}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if encoder == nil {
			return errors.New("sqlcapture: empty native baseline")
		}
		if err := encoder.Close(); err != nil {
			return err
		}
		if err := writer.Flush(); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		n.pending = &nativePending{path: file.Name(), size: int64(encoder.BytesWritten()), ceiling: ceiling, position: recovered + 1}
		keep = true
		return nil
	}); err != nil {
		return nil, err
	}
	if n.pending == nil {
		n.advance(0, recovered)
		n.readyOnce.Do(func() { close(n.ready) })
	}
	return n, nil
}

func (n *NativeCapture) advance(ceiling, position uint64) {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	n.cell.CoverTickets(ceiling, cell.LTXPosition{Epoch: n.epoch, TXID: position})
	n.provedPosition = position
	n.provedCeiling = ceiling
	close(n.changed)
	n.changed = make(chan struct{})
}

func (n *NativeCapture) commitPending(ctx context.Context) error {
	if n.pending == nil {
		return nil
	}
	if n.pending.path != "" {
		if committer, ok := n.committer.(SnapshotFileCommitter); ok {
			if err := committer.CommitSnapshotFile(ctx, n.scope, n.epoch, n.pending.position, n.pending.path, n.pending.size); err != nil {
				return err
			}
		} else {
			raw, err := os.ReadFile(n.pending.path)
			if err != nil {
				return err
			}
			if err := n.committer.Commit(ctx, n.scope, n.epoch, raw); err != nil {
				return err
			}
		}
	} else if err := n.committer.Commit(ctx, n.scope, n.epoch, n.pending.bytes); err != nil {
		return err
	}
	n.position, n.cut = n.pending.position, n.pending.cut
	n.advance(n.pending.ceiling, n.position)
	n.readyOnce.Do(func() { close(n.ready) })
	if n.pending.path != "" {
		_ = os.Remove(n.pending.path)
	}
	n.pending = nil
	return nil
}

func (n *NativeCapture) sample(ctx context.Context, w *cellstore.NativeWriter) error {
	ceiling := w.Ceiling() // sampled BEFORE observing or reading any WAL bytes
	proof, err := w.Sample()
	if errors.Is(err, commitproof.ErrNoCommit) && !n.cut.Valid {
		n.advance(ceiling, n.position) // only this capture's proved baseline era
		return nil
	}
	if err != nil {
		return err
	}
	if proof.Position == n.cut {
		n.advance(ceiling, n.position)
		return nil
	}
	if n.cut.Valid && (proof.Salt1 != n.cut.Salt1 || proof.Salt2 != n.cut.Salt2 || proof.Frames <= n.cut.Frames) {
		return errors.New("sqlcapture: native WAL era changed without proved rotation")
	}
	snap, err := wal.ReadThrough(n.cell.WALPath(), proof.Position)
	if err != nil {
		return err
	}
	if n.position == math.MaxUint64 {
		return errors.New("sqlcapture: LTX position exhausted")
	}
	pages := make(map[uint32][]byte)
	for _, frame := range snap.Frames[n.cut.Frames:] {
		if frame.PageNo <= proof.Commit {
			pages[frame.PageNo] = frame.Data
		}
	}
	if len(pages) == 0 {
		return errors.New("sqlcapture: committed cut contains no pages")
	}
	offset := int64(32) + int64(n.cut.Frames)*int64(24+proof.PageSize)
	encoded, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: proof.PageSize, Commit: proof.Commit, MinTXID: n.position + 1, MaxTXID: n.position + 1, Timestamp: time.Now().UnixMilli(), WALOffset: offset, WALSize: proof.EndOffset() - offset, WALSalt1: proof.Salt1, WALSalt2: proof.Salt2}, nativePages(pages))
	if err != nil {
		return err
	}
	n.pending = &nativePending{bytes: encoded, ceiling: ceiling, position: n.position + 1, cut: proof.Position}
	return nil
}

// Poll always retries immutable pending bytes BEFORE sampling newer coverage.
func (n *NativeCapture) Poll(ctx context.Context) error {
	_, err := n.poll(ctx, false)
	return err
}

// Idle polls can skip WAL I/O only when there is nothing to prove. Explicit
// waits and checkpoints still verify even an unchanged hook sequence.
func (n *NativeCapture) poll(ctx context.Context, idle bool) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false, errors.New("sqlcapture: native capture closed")
	}
	pending := n.pending != nil
	if err := n.commitPending(ctx); err != nil {
		return false, err
	}
	sampled := false
	err := n.cell.WithNativeWriter(ctx, func(w *cellstore.NativeWriter) error {
		if idle && !pending && w.Ceiling() == n.provedCeiling {
			unchanged, err := w.Unchanged(n.cut)
			if err != nil || unchanged {
				return err
			}
		}
		sampled = true
		return n.sample(ctx, w)
	})
	if err != nil {
		return false, err
	}
	return sampled, n.commitPending(ctx)
}

// Checkpoint proves the exact latest cut while writers are held, then rotates
// the WAL and native observation era under the same gate. No LTX counter changes
// just because SQLite checkpointed and no ticket counter is copied into LTX.
func (n *NativeCapture) Checkpoint(ctx context.Context) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return errors.New("sqlcapture: native capture closed")
	}
	if err := n.commitPending(ctx); err != nil {
		return err
	}
	return n.cell.WithNativeWriter(ctx, func(w *cellstore.NativeWriter) error {
		if err := n.sample(ctx, w); err != nil {
			return err
		}
		if err := n.commitPending(ctx); err != nil {
			return err
		}
		rotated, err := w.Rotate()
		if rotated {
			n.cut = wal.Position{}
		}
		return err
	})
}

func (n *NativeCapture) Wait(ctx context.Context, ticket cellstore.CaptureTicket) (cell.LTXPosition, error) {
	_, err := n.cell.TicketSequence(ticket)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	for {
		n.waitMu.Lock()
		if n.stopped {
			n.waitMu.Unlock()
			return cell.LTXPosition{}, errors.New("sqlcapture: native capture closed")
		}
		if position, ok := n.cell.TicketProof(ticket); ok {
			n.waitMu.Unlock()
			return position, nil
		}
		changed := n.changed
		n.waitMu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return cell.LTXPosition{}, ctx.Err()
		}
	}
}

func (n *NativeCapture) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	if !n.closed {
		n.closed = true
		n.cell.EndNativeCapture()
		n.stopped = true
		close(n.changed)
		if n.pending != nil && n.pending.path != "" {
			_ = os.Remove(n.pending.path)
		}
	}
}

func (n *NativeCapture) Position() cell.LTXPosition {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	if n.provedPosition == 0 {
		return cell.LTXPosition{}
	}
	return cell.LTXPosition{Epoch: n.epoch, TXID: n.provedPosition}
}
