package cellstore

import (
	"context"
	"errors"

	"cellhive/internal/cellstore/commitproof"
)

type commitObservation struct{ observer *commitproof.Observer }

// EnableCommitObservation is opt-in while capture-owned progress is staged.
// It must precede the activation's proved baseline and request admission. It
// retains the physical writer identity for this observation era.
// The normal legacy capture path does not call this method.
func (c *Cell) EnableCommitObservation(ctx context.Context) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.paged {
		return errors.New("cellstore: commit observation requires an open non-paged cell")
	}
	if c.commitObservation != nil {
		return nil
	}
	if err := c.AcquireReadLock(ctx); err != nil {
		return err
	}
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	observer, err := commitproof.Enable(ctx, conn)
	if err != nil {
		return err
	}
	c.commitObservation = &commitObservation{observer: observer}
	return nil
}

// WithCommitCut samples tickets BEFORE reading the exact committed WAL cut.
// Both writeMu and the only writer-pool connection remain held through fn, so
// raw host DB.Exec cannot race the file read even though it does not use Tx.
// fn must not execute SQL through c.DB. No-error from fn is not remote proof.
func (c *Cell) WithCommitCut(ctx context.Context, fn func(CaptureTicket, commitproof.Proof) error) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.commitObservation == nil {
		return errors.New("cellstore: commit observation is not active")
	}
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	ceiling := CaptureTicket{activation: c, serial: c.ticketSerial}
	proof, err := c.commitObservation.observer.SampleLatest(ctx, conn)
	if err != nil {
		return err
	}
	return fn(ceiling, proof)
}
