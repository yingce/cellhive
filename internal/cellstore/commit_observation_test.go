package cellstore

import (
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore/commitproof"
)

func TestCellCommitObservationIncludesRawWritesAndStableNoop(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Cell(t.Context(), cell.Scope{Namespace: "observe", Class: "__kv__", ID: "raw"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.EnableCommitObservation(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.ExecContext(t.Context(), `CREATE TABLE raw_data(v); INSERT INTO raw_data VALUES('bootstrap')`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "business", []byte("value"), nil); err != nil {
		t.Fatal(err)
	}
	var before commitproof.Proof
	if err := c.WithCommitCut(t.Context(), func(_ CaptureTicket, p commitproof.Proof) error {
		before = p
		return p.Validate()
	}); err != nil {
		t.Fatal(err)
	}
	if before.Sequence != 3 {
		t.Fatalf("raw/bootstrap commits missing from native observation: %d", before.Sequence)
	}
	if _, err := c.CaptureTicket(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.WithCommitCut(t.Context(), func(_ CaptureTicket, p commitproof.Proof) error {
		if p.Sequence != before.Sequence || p.Position != before.Position {
			t.Fatal("read/no-op receipt changed physical cut")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
