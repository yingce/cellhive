package cellstore

import (
	"cellhive/internal/cell"
	"context"
	"errors"
	"math"
	"sync/atomic"
)

var ErrInvalidCaptureTicket = errors.New("cellstore: invalid or expired capture ticket")

// CaptureTicket is an opaque request barrier within one Cell activation.
// It is not an LTX position, follower sequence, or persistent bookmark.
// A nonzero ticket is required even for a read receipt or no-op transaction.
type CaptureTicket struct {
	activation *Cell
	serial     uint64
	legacyTXID uint64
	proof      *ticketProof
}

type ticketProof struct {
	position atomic.Pointer[cell.LTXPosition]
}

// CaptureTicket requests coverage AFTER an operation while its Cell is pinned.
// The legacy watermark is a temporary bridge until committed-cut capture is
// wired end to end. It must not be replaced with a last-captured LTX counter.
func (c *Cell) CaptureTicket(ctx context.Context) (CaptureTicket, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return CaptureTicket{}, err
	}
	if c.closed.Load() || c.ticketSerial == math.MaxUint64 {
		return CaptureTicket{}, ErrInvalidCaptureTicket
	}
	if !c.nativeCapture && !c.nativeFormat {
		if err := c.loadTxID(ctx); err != nil {
			return CaptureTicket{}, err
		}
	}
	c.ticketSerial++
	ticket := CaptureTicket{activation: c, serial: c.ticketSerial, legacyTXID: c.txid}
	if c.nativeCapture || c.nativeFormat {
		ticket.proof = &ticketProof{}
		c.ticketMu.Lock()
		if c.unprovedTickets == nil {
			c.unprovedTickets = make(map[uint64]*ticketProof)
		}
		c.unprovedTickets[ticket.serial] = ticket.proof
		c.ticketMu.Unlock()
	}
	return ticket, nil
}

// CoverTickets assigns each issued request its first successful persistent
// proof and forgets it from the capture's pending set. The ticket itself retains
// that immutable position, avoiding unbounded per-activation coverage history.
func (c *Cell) CoverTickets(ceiling uint64, position cell.LTXPosition) {
	c.ticketMu.Lock()
	defer c.ticketMu.Unlock()
	if c.closed.Load() {
		return
	}
	for serial, proof := range c.unprovedTickets {
		if serial <= ceiling {
			p := position
			proof.position.CompareAndSwap(nil, &p)
			delete(c.unprovedTickets, serial)
		}
	}
}

func (c *Cell) TicketProof(ticket CaptureTicket) (cell.LTXPosition, bool) {
	if c.closed.Load() || ticket.activation != c || ticket.proof == nil {
		return cell.LTXPosition{}, false
	}
	p := ticket.proof.position.Load()
	if p == nil {
		return cell.LTXPosition{}, false
	}
	return *p, true
}

// TicketTXID is only the legacy capture adapter. Keeping the mapping here
// prevents callers from interpreting a ticket serial as a durable position.
func (c *Cell) TicketTXID(ticket CaptureTicket) (uint64, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.nativeCapture || c.nativeFormat || ticket.activation != c || ticket.serial == 0 || ticket.serial > c.ticketSerial || ticket.legacyTXID == 0 || c.closed.Load() {
		return 0, ErrInvalidCaptureTicket
	}
	return ticket.legacyTXID, nil
}
