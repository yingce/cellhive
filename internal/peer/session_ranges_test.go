package peer

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
)

func TestRangeCompactionPreservesOrderAndCursors(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "sparse"
	dir := s.sessionDir(session)
	path := filepath.Join(dir, sessionLogName)
	scope := cell.Scope{Namespace: "n", Class: "kv", ID: "hot"}
	frame := func(id uint64) SessionAppend {
		seg := nativePeerFile(ltx.Header{StartTxID: id, EndTxID: id}, bytes.Repeat([]byte{byte(id)}, 4096))
		return SessionAppend{Scope: scope, Epoch: 1, Segments: [][]byte{seg}}
	}
	var frames []SessionAppend
	for i := uint64(1); i <= 10; i++ {
		frames = append(frames, frame(i))
	}
	if _, err = s.AppendSessionGroup(t.Context(), session, frames); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	_, next, offset, err := s.TailScopePage(session, scope.String(), 0, 10, 0, 3, 0)
	if err != nil || next != 3 {
		t.Fatal(next, err)
	}
	syncErr := errors.New("directory sync interrupted")
	s.syncDir = func(string) error { return syncErr }
	err = s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) {
		return []int{0, 4, 4, 4, 0, 6, 7, 8, 9, 0}, nil
	})
	if !errors.Is(err, syncErr) {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || after.Size() >= before.Size()/2 {
		t.Fatal("expected sparse file", err)
	}
	t.Logf("10 frames, 3 retained: %d -> %d bytes", before.Size(), after.Size())
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Head(session); err != nil || n != 10 {
		t.Fatal(n, err)
	}
	if seqs, err := s.AppendSessionGroup(t.Context(), session, []SessionAppend{frame(11)}); err != nil || seqs[0] != 11 {
		t.Fatal(seqs, err)
	}
	var records []SessionFragment
	for next < 11 {
		page, n, pos, err := s.TailScopePage(session, scope.String(), next, 11, offset, 2, 0)
		if err != nil || n <= next || pos <= offset {
			t.Fatal(next, n, pos, err)
		}
		records = append(records, page...)
		next, offset = n, pos
	}
	if len(records) != 3 || records[0].Sequence != 5 || records[1].Sequence != 10 || records[2].Sequence != 11 {
		t.Fatal("lost cursor")
	}
	if _, err := s.Seal(session); err != nil {
		t.Fatal(err)
	}
	for cursor, want := range map[uint64]uint64{0: 1, 1: 4, 2: 4, 3: 4, 4: 5, 5: 9, 9: 10, 10: 11} {
		page, err := s.TailPage(session, cursor, 1, 0)
		if err != nil || len(page) != 1 || page[0].Sequence != want || page[0].BucketCovered != (want == 4 || want == 9) {
			t.Fatal(cursor, want, err)
		}
	}
	page, n, pos, err := s.TailScopePage(session, scope.String(), 0, 11, 0, 1, 0)
	if err != nil || len(page) != 1 || n != 4 {
		t.Fatal(n, err)
	}
	page, n, pos, err = s.TailScopePage(session, scope.String(), n, 11, pos, 10, 0)
	if err != nil || len(page) != 3 || page[0].Sequence != 5 || n != 11 || pos != offset {
		t.Fatal(n, pos, offset, err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[40] ^= 1
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.TailPage(session, 1, 10, 0); err == nil {
		t.Fatal("corrupt coverage accepted")
	}
}

func TestRangeCompactionAcrossRollover(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "range-roll"
	dir := s.sessionDir(session)
	scope := cell.Scope{Namespace: "n", Class: "kv", ID: "mixed"}
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("pending"))
	a := SessionAppend{Scope: scope, Epoch: 1, Segments: [][]byte{seg}}
	s.maxSessionBytes = prefixSize + 3*int64(len(encodeSessionRecord(1, scope.String(), 1, a.Segments)))
	for range 2 {
		if _, err = s.AppendSessionGroup(t.Context(), session, []SessionAppend{a, a, a}); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) {
		return []int{0, 2, 4, 4, 0, 6}, nil
	}); err != nil {
		t.Fatal(err)
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Head(session); err != nil || n != 6 {
		t.Fatal(n, err)
	}
	page, n, pos, err := s.TailScopePage(session, scope.String(), 0, 6, 0, 10, 0)
	if err != nil || n != 6 || len(page) != 2 || page[0].Sequence != 1 || page[1].Sequence != 5 {
		t.Fatal(n, len(page), err)
	}
	if err = s.compact(t.Context(), dir, 1, func(_ context.Context, _ cell.Scope, _ uint64, raw [][]byte) ([]int, error) {
		if len(raw) != 2 {
			t.Fatal("rechecked confirmed records", len(raw))
		}
		return []int{1, 0}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, previousLogName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if n, err := s.Seal(session); err != nil || n != 6 {
		t.Fatal(n, err)
	}
	page, n, off, err := s.TailScopePage(session, scope.String(), 0, 6, 0, 10, 0)
	if err != nil || n != 4 || len(page) != 0 {
		t.Fatal(n, err)
	}
	page, n, off, err = s.TailScopePage(session, scope.String(), n, 6, off, 10, 0)
	if err != nil || n != 6 || len(page) != 1 || page[0].Sequence != 5 || pos != off {
		t.Fatal(n, pos, off, err)
	}
}

func TestRangeCompactionAtProductionThreshold(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "busy"
	dir := s.sessionDir(session)
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "busy"}
	payload := make([]byte, 4096)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, payload)
	a := SessionAppend{Scope: sc, Epoch: 1, Segments: [][]byte{seg}}
	n := 1 + sessionCompactAt/len(encodeSessionRecord(1, sc.String(), 1, a.Segments))
	frames := make([]SessionAppend, n)
	for i := range frames {
		frames[i] = a
	}
	frames[0].Epoch = 2
	if _, err = s.AppendSessionGroup(t.Context(), session, frames); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, sessionLogName)
	before, err := os.Stat(path)
	if err != nil || before.Size() < sessionCompactAt {
		t.Fatal(err)
	}
	missing := errors.New("no proof")
	err = s.compact(t.Context(), dir, sessionCompactAt, func(_ context.Context, _ cell.Scope, e uint64, raw [][]byte) ([]int, error) {
		if e == 2 {
			return nil, missing
		}
		matches := make([]int, len(raw))
		for i := range matches {
			matches[i] = i + 1
		}
		return matches, nil
	})
	if !errors.Is(err, missing) {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || after.Size() != int64(96+len(encodeSessionRecord(1, sc.String(), 2, a.Segments))) {
		t.Fatal("expected one frame and one range", err)
	}
	t.Logf("%d frames: %d -> %d bytes", n, before.Size(), after.Size())
	if head, err := s.Seal(session); err != nil || head != uint64(n) {
		t.Fatal(head, err)
	}
	first, err := s.TailPage(session, 0, 256, 0)
	if err != nil || len(first) != 1 || first[0].Epoch != 2 || !bytes.Equal(first[0].Segments[0], seg) {
		t.Fatal("unverified epoch lost", err)
	}
	rest, err := s.TailPage(session, 1, 256, 0)
	if err != nil || len(rest) != 1 || !rest[0].BucketCovered || rest[0].Sequence != uint64(n) {
		t.Fatal("verified suffix replayed", err)
	}
	if err = s.Reclaim(session); err != nil {
		t.Fatal(err)
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.discoverLargeSessions(); err != nil {
		t.Fatal(err)
	}
	if err = s.compact(t.Context(), dir, sessionCompactAt, func(_ context.Context, _ cell.Scope, e uint64, raw [][]byte) ([]int, error) {
		if e != 2 || len(raw) != 1 || !bytes.Equal(raw[0], seg) {
			t.Fatal("wrong remaining proof")
		}
		return []int{1}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("deferred reclaim not completed", err)
	}
}

func TestRangeCompactionRetainsPartialProofGroup(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "partial"
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "partial"}
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("partial"))
	a := SessionAppend{Scope: sc, Epoch: 1, Segments: [][]byte{seg}}
	double := a
	double.Segments = [][]byte{seg, seg}
	if _, err = s.AppendSessionGroup(t.Context(), session, []SessionAppend{a, double, a}); err != nil {
		t.Fatal(err)
	}
	if err = s.compact(t.Context(), s.sessionDir(session), 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) {
		return []int{2, 2, 0, 4}, nil
	}); err != nil {
		t.Fatal(err)
	}
	page, err := s.TailOpenPage(session, 0, 3, 256, 0)
	if err != nil || len(page) != 2 || len(page[1].Segments) != 2 {
		t.Fatal("partially verified group split", err)
	}
	page, err = s.TailOpenPage(session, 2, 3, 256, 0)
	if err != nil || len(page) != 1 || !page[0].BucketCovered || page[0].Sequence != 3 {
		t.Fatal("independent proof blocked", err)
	}
}

func TestSmallCronSessionRecheckedAfterRestart(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "ns", Class: cell.CronClass, ID: "w"}
	for tx := uint64(1); tx <= 2; tx++ {
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte{byte(tx)})
		if _, _, err := s.AppendBatchSession(t.Context(), "small", sc, 3, [][]byte{seg}); err != nil {
			t.Fatal(err)
		}
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.discoverLargeSessions(); err != nil {
		t.Fatal(err)
	}
	proof := func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) { return []int{1, 0}, nil }
	if err := s.compact(t.Context(), s.sessionDir("small"), 1, proof); err != nil {
		t.Fatal(err)
	}
	page, n, pos, err := s.TailScopePage("small", sc.String(), 0, 2, 0, 10, 0)
	if err != nil || n != 1 || len(page) != 0 {
		t.Fatal(page, n, err)
	}
	page, n, _, err = s.TailScopePage("small", sc.String(), n, 2, pos, 10, 0)
	if err != nil || n != 2 || len(page) != 1 || page[0].Sequence != 2 {
		t.Fatal(page, n, err)
	}
}
