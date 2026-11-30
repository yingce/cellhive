package peer

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
)

func TestCompactActiveSessionPreservesCursorsAndConcurrentSuffix(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "tenant", Class: "kv", ID: "name"}
	const session = "hot"
	dir := s.sessionDir(session)
	appendTx := func(tx uint64) {
		t.Helper()
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte{byte(tx)})
		if _, _, err := s.AppendBatchSession(t.Context(), session, sc, 2, [][]byte{seg}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(1); i <= 6; i++ {
		appendTx(i)
	}
	_, next, offset, err := s.TailScopePage(session, sc.String(), 0, 6, 0, 1, 0)
	if err != nil || next != 1 {
		t.Fatalf("initial cursor %d %v", next, err)
	}
	path := filepath.Join(dir, sessionLogName)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("bucket unavailable")
	if err := s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) { return nil, unavailable }); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, original) {
		t.Fatal("changed file on failed proof", err)
	}
	if err := s.compact(t.Context(), dir, 1, func(_ context.Context, k cell.Scope, e uint64, segs [][]byte) ([]int, error) {
		if k != sc || e != 2 {
			t.Fatal("wrong scope/epoch")
		}
		appendTx(7)
		return []int{1, 2, 4, 4, 0, 0}, nil
	}); err != nil {
		t.Fatal(err)
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if head, err := s.Head(session); head != 7 || err != nil {
		t.Fatalf("restart head %d %v", head, err)
	}
	records, next, offset, err := s.TailScopePage(session, sc.String(), next, 6, offset, 2, 0)
	if err != nil || len(records) != 0 || next != 4 {
		t.Fatalf("skip verified prefix %d %v", next, err)
	}
	records, next, _, err = s.TailScopePage(session, sc.String(), next, 6, offset, 10, 0)
	if err != nil || len(records) != 2 || next != 6 || records[0].Sequence != 5 {
		t.Fatalf("live suffix %d %v", next, err)
	}
	appendTx(8)
	if err := s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) {
		return []int{2, 2, 0, 0}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if final, err := s.Seal(session); err != nil || final != 8 {
		t.Fatalf("seal %d %v", final, err)
	}
	page, err := s.TailPage(session, 2, 10, 0)
	if err != nil || len(page) != 1 || !page[0].BucketCovered || page[0].Sequence != 6 {
		t.Fatalf("checkpoint %+v %v", page, err)
	}
	page, err = s.TailPage(session, 6, 10, 0)
	if err != nil || len(page) != 2 || page[0].Sequence != 7 || page[1].Sequence != 8 {
		t.Fatalf("sealed suffix %+v %v", page, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[20] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.TailPage(session, 0, 10, 0); err == nil {
		t.Fatal("corrupt checkpoint accepted")
	}
}

func TestSessionBackpressurePreservesPriorACK(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "k"}
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("kept"))
	path, _, err := s.AppendBatchSession(t.Context(), "full", sc, 1, [][]byte{seg})
	if err != nil {
		t.Fatal(err)
	}
	state, _ := s.sessionLogs.Load(s.sessionDir("full"))
	state.(*sessionLog).size = sessionLimit
	if _, _, err = s.AppendBatchSession(t.Context(), "full", sc, 1, [][]byte{seg}); err == nil {
		t.Fatal("full spool acknowledged")
	}
	if seq, _, err := scanSessionState(path); err != nil || seq != 1 {
		t.Fatalf("original frame %d %v", seq, err)
	}
}
