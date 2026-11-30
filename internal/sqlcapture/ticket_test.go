package sqlcapture

import (
	"context"
	"errors"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
)

func TestTicketProofIsActivationScopedAndWaitsForCoverage(t *testing.T) {
	s, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	scope := cell.Scope{Namespace: "n", Class: "__kv__", ID: "ticket-proof"}
	db, err := s.Cell(t.Context(), scope)
	if err != nil {
		t.Fatal(err)
	}
	baseline, _ := db.TxID(t.Context())
	c, err := New(db, scope, 7, baseline, &recordingCommitter{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.cursor.Close()
	if err := c.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	txid, err := db.PutTx(t.Context(), "new", []byte("value"), nil)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := db.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if position, err := c.WaitTicket(ctx, ticket); !errors.Is(err, context.DeadlineExceeded) || position.TXID != 0 {
		t.Fatalf("unproven ticket yielded position=%+v err=%v", position, err)
	}
	if err := c.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	position, err := c.WaitTicket(t.Context(), ticket)
	if err != nil || position.Epoch != 7 || position.TXID != txid {
		t.Fatalf("proof position=%+v err=%v", position, err)
	}
	noop, err := db.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.WaitTicket(t.Context(), noop); err != nil || got != position {
		t.Fatalf("no-op proof=%+v err=%v", got, err)
	}
	if _, err := c.WaitTicket(t.Context(), cellstore.CaptureTicket{}); !errors.Is(err, cellstore.ErrInvalidCaptureTicket) {
		t.Fatalf("zero ticket err=%v", err)
	}
}
