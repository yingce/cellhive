package replica

import (
	"bytes"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"io"
	"testing"
)

func TestFollowerCoverageRequiresExactEpochAndIntactBucket(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "k"}
	key, _, err := m.Append(t.Context(), sc, 1, nativeBlob(t, 1, 5, 1))
	if err != nil {
		t.Fatal(err)
	}
	if r, err := m.followerCoverage(t.Context(), sc, 2); err != nil || r.last != 0 {
		t.Fatalf("predecessor counted %+v %v", r, err)
	}
	if r, err := m.followerCoverage(t.Context(), sc, 1); err != nil || r.first != 1 || r.last != 5 {
		t.Fatalf("expected coverage %+v %v", r, err)
	}
	raw := nativeBlob(t, 1, 5, 1)
	raw[len(raw)-1] ^= 1
	if _, err = m.resourceObjects().Put(t.Context(), key, raw); err != nil {
		t.Fatal(err)
	}
	if _, err = m.followerCoverage(t.Context(), sc, 1); err == nil {
		t.Fatal("corrupt remote LTX proved coverage")
	}
}

func TestFollowerTrimmingRequiresMatchingBatchContents(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "content"}
	raw := [][]byte{nativeBlob(t, 1, 1, 10), nativeBlob(t, 2, 2, 20), nativeBlob(t, 3, 3, 30)}
	if _, _, err := m.Append(t.Context(), sc, 2, raw[0]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.AppendBatch(t.Context(), sc, 2, raw[1:]); err != nil {
		t.Fatal(err)
	}
	group, err := m.VerifyFollowerSegments(t.Context(), sc, 2, raw)
	if err != nil || len(group) != 3 || group[0] != 1 || group[1] != 3 || group[2] != 3 {
		t.Fatalf("verified groups %v %v", group, err)
	}
	raw[2] = nativeBlob(t, 3, 3, 99)
	if _, err = m.VerifyFollowerSegments(t.Context(), sc, 2, raw); err == nil {
		t.Fatal("a valid bucket chain with different contents authorized trim")
	}
}

func TestFollowerProofAfterL0Compaction(t *testing.T) {
	m := newManager(t)
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "compacted"}
	raw := [][]byte{nativeBlob(t, 1, 1, 10), nativeBlob(t, 2, 2, 20)}
	var merged bytes.Buffer
	if _, err := ltx.CompactNative(&merged, []io.Reader{bytes.NewReader(raw[0]), bytes.NewReader(raw[1])}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.AppendLevel(t.Context(), sc, 2, 1, merged.Bytes()); err != nil {
		t.Fatal(err)
	}
	group, err := m.VerifyFollowerSegments(t.Context(), sc, 2, raw)
	if err != nil || len(group) != 2 || group[0] != 2 || group[1] != 2 {
		t.Fatalf("compacted group %v %v", group, err)
	}
}
