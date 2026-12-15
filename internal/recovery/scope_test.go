package recovery_test

import (
	"net/http/httptest"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/nodelog"
	"cellhive/internal/peer"
	"cellhive/internal/recovery"
	"cellhive/internal/replica"
	"cellhive/internal/server"
)

func TestScopedTakeoverBeforeArchive(t *testing.T) {
	ctx := t.Context()
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spool, err := peer.NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(server.New(server.Deps{Cfg: recoveryTestConfig(""), Spool: spool}).Handler())
	defer h.Close()
	nl := nodelog.New(b, "dead")
	if _, err := nl.Open(ctx, "old", 1, []string{h.URL}); err != nil {
		t.Fatal(err)
	}
	a := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "a"}
	other := a
	other.ID = "b"
	for _, sc := range []cell.Scope{other, a} {
		if _, _, err := spool.AppendBatchSession(ctx, "old", sc, 1, [][]byte{nativeRecoverySegment(t, 1, []byte(sc.ID))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := recovery.CheckFreshSession(ctx, nl, "dead", "fresh"); err != nil {
		t.Fatal(err)
	}
	if err := recovery.CheckFreshSession(ctx, nl, "dead", "old"); err == nil {
		t.Fatal("reused session accepted")
	}
	rep := replica.New(b)
	m := recovery.New(rep, peer.NewHTTPTransport(recoveryPeerKey(), nil))
	for range 2 {
		if n, err := m.RecoverScope(ctx, nl, "dead", "old", a); err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
	record, _, err := nl.Get(ctx, "dead", "old")
	if err != nil || record.Status != nodelog.StatusRecovering || len(record.Progress)+len(record.CoveredSeq) != 0 {
		t.Fatal(record, err)
	}
	if files, err := rep.ListSegments(ctx, a, 1); err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	if files, err := rep.ListSegments(ctx, other, 1); err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
	if n, err := m.Recover(ctx, nl, "dead", "old"); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	record, _, err = nl.Get(ctx, "dead", "old")
	if err != nil || record.Status != nodelog.StatusSealed || record.CoveredSeq[h.URL] != 2 {
		t.Fatal(record, err)
	}
	if files, err := rep.ListSegments(ctx, other, 1); err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
}
