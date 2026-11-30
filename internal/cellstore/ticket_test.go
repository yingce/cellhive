package cellstore

import (
	"testing"

	"cellhive/internal/cell"
)

func TestCaptureTicketActivationAndNoop(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Cell(t.Context(), cell.Scope{Namespace: "n", Class: "__kv__", ID: "tickets"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := c.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.CaptureTicket(t.Context())
	if err != nil || first == second {
		t.Fatalf("no-op request did not allocate a distinct ticket: %v", err)
	}
	old, err := c.TicketTXID(first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "next", []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
	if got, err := c.TicketTXID(first); err != nil || got != old {
		t.Fatalf("ticket moved with later write: %d != %d, %v", got, old, err)
	}
	if _, err := c.TicketTXID(CaptureTicket{}); err == nil {
		t.Fatal("zero ticket accepted")
	}
	path := c.Path
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenAt(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.TicketTXID(first); err == nil {
		t.Fatal("ticket from prior activation accepted")
	}
	if _, err := c.CaptureTicket(t.Context()); err == nil {
		t.Fatal("closed activation issued ticket")
	}
}
