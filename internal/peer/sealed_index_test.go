package peer

import (
	"bufio"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
)

func TestSealedIndexSkipsUnrelatedFramesAndChecksSequence(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := cell.Scope{Namespace: "demo", Class: "kv", ID: "a"}
	b := a
	b.ID = "b"
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("data"))
	var group []SessionAppend
	for i := 0; i < 601; i++ {
		sc := b
		if i == 1 || i == 599 {
			sc = a
		}
		group = append(group, SessionAppend{Scope: sc, Epoch: 1, Segments: [][]byte{seg}})
	}
	if _, err = s.AppendSessionGroup(t.Context(), "old", group); err != nil {
		t.Fatal(err)
	}
	final, err := s.Seal("old")
	if err != nil {
		t.Fatal(err)
	}
	first, next, off, err := s.TailScopePage("old", a.String(), 0, final, 0, 1, 0)
	if err != nil || len(first) != 1 || first[0].Sequence != 2 || next != 599 {
		t.Fatal(next, err)
	}
	last, end, _, err := s.TailScopePage("old", a.String(), next, final, off, 1, 0)
	if err != nil || len(last) != 1 || last[0].Sequence != 600 || end != final {
		t.Fatal(end, err)
	}
	if err = os.Truncate(filepath.Join(s.sessionDir("old"), sessionLogName), off); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = s.TailScopePage("old", a.String(), 0, final, 0, 1, 0); err == nil {
		t.Fatal("used stale index after truncation")
	}
}

// Exercise a USW-sized sequence space with synthetic payloads. A sparse
// lookup should complete in one response even for the last cell in the log.
func TestSealedIndexLargeSession(t *testing.T) {
	const final = 352179
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := s.sessionDir("large")
	if err = s.ensureSessionDir(dir); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, sessionLogName))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := bufio.NewWriterSize(f, 128<<10)
	frame := encodeSessionRecord(1, "demo/__kv__/hot", 1, [][]byte{[]byte("frame")})
	for i := uint64(1); i < final; i++ {
		binary.BigEndian.PutUint64(frame[4:], i)
		if _, err = w.Write(frame); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = w.Write(encodeSessionRecord(final, "demo/__kv__/sparse", 1, [][]byte{[]byte("last")})); err != nil {
		t.Fatal(err)
	}
	if err = w.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Seal("large"); err != nil || n != final {
		t.Fatal(n, err)
	}
	for range 2 {
		start := time.Now()
		got, next, _, err := s.TailScopePage("large", "demo/__kv__/sparse", 0, final, 0, 256, 0)
		if err != nil || next != final || len(got) != 1 || got[0].Sequence != final {
			t.Fatal(next, len(got), err)
		}
		t.Logf("sparse lookup in %d frames: %v", final, time.Since(start))
	}
}
