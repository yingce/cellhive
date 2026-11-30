package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore/commitproof"
	"cellhive/internal/wal"
)

// NativeWriter is valid only within WithNativeWriter. The gate holds writeMu
// AND the sole physical writer connection, including during WAL file reads.
type NativeWriter struct {
	cell *Cell
	conn *sql.Conn
	ctx  context.Context
}

var ErrNativeProgress = errors.New("cellstore: native progress requires a ticket proof, not SQL txid")

func (c *Cell) WithNativeWriter(ctx context.Context, fn func(*NativeWriter) error) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.commitObservation == nil {
		return errors.New("cellstore: native capture not initialized")
	}
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(&NativeWriter{cell: c, conn: conn, ctx: ctx})
}

func (w *NativeWriter) Ceiling() uint64 { return w.cell.ticketSerial }
func (w *NativeWriter) Unchanged(cut wal.Position) (bool, error) {
	return w.cell.commitObservation.observer.Unchanged(w.ctx, w.conn, cut)
}

func (w *NativeWriter) Sample() (commitproof.Proof, error) {
	return w.cell.commitObservation.observer.SampleLatest(w.ctx, w.conn)
}

// Rotate is allowed only AFTER the caller has proved Sample's complete cut.
// No callbacks or SQL writers may interleave the checkpoint, reset and pin.
func (w *NativeWriter) Rotate() (bool, error) {
	if err := w.cell.ReleaseReadLock(w.ctx); err != nil {
		return false, err
	}
	var busy, log, done int
	if err := w.conn.QueryRowContext(w.ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &log, &done); err != nil {
		_ = w.cell.AcquireReadLock(w.ctx)
		return false, err
	}
	observer, err := commitproof.Reset(w.ctx, w.conn)
	if err != nil {
		return false, err
	}
	w.cell.commitObservation.observer = observer
	if err := w.cell.AcquireReadLock(w.ctx); err != nil {
		return true, err
	}
	// A busy checkpoint may have backfilled all frames without truncating.
	// Reset the observation boundary anyway: the next writer may restart WAL
	// after an external reader exits. All preceding data is already proved.
	if busy != 0 {
		return true, fmt.Errorf("cellstore: native checkpoint busy=%d", busy)
	}
	return true, nil
}

// DiskEvictionPosition rejects native handles whose local state may have
// advanced beyond verified recovery. The caller rechecks under the eviction gate.
func (c *Cell) DiskEvictionPosition(ctx context.Context, epoch uint64) (cell.LTXPosition, error) {
	if c.closed.Load() {
		return cell.LTXPosition{}, errors.New("cellstore: disk eviction handle closed")
	}
	if !c.nativeFormat {
		txid, err := c.TxID(ctx)
		return cell.LTXPosition{Epoch: epoch, TXID: txid}, err
	}
	err := c.WithNativeWriter(ctx, func(w *NativeWriter) error {
		pristine, err := w.atRecoveryPosition()
		if err == nil && !pristine {
			return ErrNativeProgress
		}
		return err
	})
	if err != nil {
		return cell.LTXPosition{}, err
	}
	return c.recoveredPosition, nil
}

func (w *NativeWriter) atRecoveryPosition() (bool, error) {
	if !w.cell.pristineRecovery || w.cell.nativeCapture {
		return false, nil
	}
	return w.Unchanged(wal.Position{})
}

// EndNativeCapture forces verified recovery before a stopped activation can be reused.
func (c *Cell) EndNativeCapture() { c.captureEnded.Store(true) }

// StartNativeCapture fixes a stable full image and installs a fresh observation
// era before releasing any writer. Baseline publication is the caller's duty;
// unproven pending bytes must remain immutable while new writes accumulate.
func (c *Cell) StartNativeCapture(ctx context.Context, resume cell.LTXPosition, image func(uint64, func(SnapshotPartFunc) error) error) error {
	if err := c.EnableCommitObservation(ctx); err != nil {
		return err
	}
	return c.WithNativeWriter(ctx, func(w *NativeWriter) error {
		if c.nativeCapture {
			return errors.New("cellstore: native capture already owns activation")
		}
		if resume.TXID != 0 && resume == c.recoveredPosition {
			ok, err := w.atRecoveryPosition()
			if err != nil {
				return err
			}
			if ok {
				c.nativeCapture = true
				return nil
			}
		}
		c.pristineRecovery = false // Rotate resets observation history, even on some errors.
		if _, err := w.Rotate(); err != nil {
			return err
		}
		if err := image(w.Ceiling(), func(fn SnapshotPartFunc) error { _, _, _, err := c.snapshotStreamAt(ctx, 8<<20, 0, fn); return err }); err != nil {
			return err
		}
		c.nativeCapture = true
		return nil
	})
}

// TicketSequence validates activation identity without converting it to an LTX
// position. Only the corresponding native capture may map this sequence.
func (c *Cell) TicketSequence(ticket CaptureTicket) (uint64, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.nativeCapture || c.closed.Load() || ticket.activation != c || ticket.proof == nil || ticket.serial == 0 || ticket.serial > c.ticketSerial {
		return 0, ErrInvalidCaptureTicket
	}
	return ticket.serial, nil
}
