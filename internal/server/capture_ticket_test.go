package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/d1"
	"cellhive/internal/queue"
)

func TestCapturedWriteProofReturnsPersistentPositionForNoop(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "ticket", Class: "__kv__", ID: "proof"}
	s.Capture = &cellcapture.Manager{
		Store: s.Store, Committer: replicaCommitter{rep: s.Replica}, AutoSnapshot: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, 9, nil },
	}
	defer s.Capture.Stop()
	position, err := s.capturedWriteProof(t.Context(), sc, func() error {
		c, err := s.Store.Cell(t.Context(), sc)
		if err != nil {
			return err
		}
		return c.Put(t.Context(), "k", []byte("v"), nil)
	})
	if err != nil || position.Epoch != 9 || position.TXID < 2 {
		t.Fatalf("proof=%+v err=%v", position, err)
	}
	noop, err := s.capturedWriteProof(t.Context(), sc, func() error { return nil })
	if err != nil || noop != position {
		t.Fatalf("no-op proof=%+v want=%+v err=%v", noop, position, err)
	}
	if _, err := s.Capture.WaitTicket(t.Context(), sc, cellstore.CaptureTicket{}); !errors.Is(err, cellstore.ErrInvalidCaptureTicket) {
		t.Fatalf("zero ticket bypass: %v", err)
	}
	want := errors.New("application failed")
	failed, err := s.capturedWriteProof(t.Context(), sc, func() error { return want })
	if !errors.Is(err, want) || failed.TXID != 0 {
		t.Fatalf("failed write proof=%+v err=%v", failed, err)
	}
}

func TestNativeServerD1QueueAndNoMetadataUpdates(t *testing.T) {
	s, rep, _ := captureServer(t)
	s.Queue = queue.New(s.Store)
	s.Store.NativeSchema = true
	s.Store.RecoverVerified = (cellcapture.ImageRecovery{Replica: rep, Replay: func(context.Context, cell.Scope) error { return nil }, Verify: func(context.Context, cell.Scope) error { return nil }}).Recover
	s.Capture.NativeCuts = true
	defer s.Capture.Stop()
	token := mint(t, s, "acme", "d1", "DB")
	for _, q := range []string{`{"sql":"CREATE TABLE values_table(v)"}`, `{"sql":"INSERT INTO values_table VALUES('one'),('two')"}`, `{"sql":"SELECT * FROM values_table"}`} {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/d1/query?ns=acme&db=DB", strings.NewReader(q))
		req.Header.Set("Authorization", "Bearer "+token)
		s.Handler().ServeHTTP(rr, req)
		if rr.Code != 200 {
			t.Fatalf("query=%d %s", rr.Code, rr.Body.String())
		}
	}
	c, err := s.Store.Cell(t.Context(), d1.Scope("acme", "DB"))
	if err != nil {
		t.Fatal(err)
	}
	var d1rows int
	if err := c.DB.QueryRow(`SELECT count(*) FROM values_table`).Scan(&d1rows); err != nil || d1rows != 2 {
		t.Fatalf("D1 rows=%d err=%v", d1rows, err)
	}
	var meta int
	if err := c.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&meta); err != nil || meta != 0 {
		t.Fatalf("D1 hot metadata rows=%d err=%v", meta, err)
	}
	qscope := cell.Scope{Namespace: "test", Class: "__queue__", ID: "native-q"}
	if _, err := s.Owner.Claim(t.Context(), qscope, time.Now()); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := s.capturedWrite(t.Context(), qscope, func() error {
			_, err := s.Queue.Send(t.Context(), "test", "native-q", []byte("body"), "text", 0, "same-key")
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	qcell, err := s.Store.Cell(t.Context(), qscope)
	if err != nil {
		t.Fatal(err)
	}
	if err := qcell.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&meta); err != nil || meta != 0 {
		t.Fatalf("Queue hot metadata rows=%d err=%v", meta, err)
	}
	kvToken := mint(t, s, "acme", "kv", "KV")
	for _, path := range []string{"/v1/kv/put?ns=acme&key=native-kv", "/v1/kv/put?ns=acme&key=native-kv&if_exists=absent"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("value"))
		req.Header.Set("Authorization", "Bearer "+kvToken)
		rr := httptest.NewRecorder()
		s.Handler().ServeHTTP(rr, req)
		if rr.Code != 200 {
			t.Fatalf("native KV=%d %s", rr.Code, rr.Body.String())
		}
	}
}
