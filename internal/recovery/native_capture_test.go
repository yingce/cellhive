package recovery_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/nodelog"
	"cellhive/internal/peer"
	"cellhive/internal/recovery"
	"cellhive/internal/replica"
	"cellhive/internal/server"
	"cellhive/internal/sqlcapture"
)

type nativeCommitFunc func(context.Context, cell.Scope, uint64, []byte) error

func (f nativeCommitFunc) Commit(ctx context.Context, sc cell.Scope, ep uint64, b []byte) error {
	return f(ctx, sc, ep, b)
}

func TestNativeLostAckFollowerRecoveryRestoresRowsAndNextWrite(t *testing.T) {
	ctx := t.Context()
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spool, err := peer.NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	follower := server.New(server.Deps{Cfg: recoveryTestConfig(""), Spool: spool})
	h := httptest.NewServer(follower.Handler())
	defer h.Close()
	transport := peer.NewHTTPTransport(recoveryPeerKey(), nil).WithSession("native-lost-ack")
	nl := nodelog.New(b, "native-owner")
	if _, err := nl.Open(ctx, "native-lost-ack", 1, []string{h.URL}); err != nil {
		t.Fatal(err)
	}
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NativeSchema = true
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "lost-ack"}
	c, err := store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	lost := false
	committer := nativeCommitFunc(func(ctx context.Context, sc cell.Scope, ep uint64, raw []byte) error {
		if err := transport.Append(ctx, h.URL, sc, ep, raw); err != nil {
			return err
		}
		if lost {
			return errors.New("reply lost AFTER follower fsync")
		}
		return nil
	})
	n, err := sqlcapture.NewNative(ctx, c, sc, 1, 0, committer)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if _, err := c.PutTx(ctx, key, []byte(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	lost = true
	if err := n.Poll(ctx); err == nil {
		t.Fatal("fixture did not lose ack")
	}
	n.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	if keys, err := rep.ListSegments(ctx, sc, 1); err != nil || len(keys) != 0 {
		t.Fatalf("uploaded before recovery=%v err=%v", keys, err)
	}
	coordinator := recovery.New(rep, transport)
	replays := 0
	r := cellcapture.ImageRecovery{Replica: rep,
		Replay: func(ctx context.Context, _ cell.Scope) error {
			count, err := coordinator.Recover(ctx, nl, "native-owner", "native-lost-ack")
			replays += count
			return err
		},
		Verify: func(context.Context, cell.Scope) error { return nil },
	}
	restarted, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	restarted.NativeSchema = true
	restarted.RecoverVerified = r.Recover
	restored, err := restarted.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	if replays != 2 {
		t.Fatalf("follower recovery replayed %d want baseline+delta", replays)
	}
	position := restored.RecoveryPosition()
	if position.Epoch != 1 || position.TXID != 2 {
		t.Fatalf("recovered position=%+v", position)
	}
	var rows int
	if err := restored.DB.QueryRow(`SELECT count(*) FROM _cf_kv`).Scan(&rows); err != nil || rows != 3 {
		t.Fatalf("lostack rows=%d err=%v", rows, err)
	}
	next, err := sqlcapture.NewNative(ctx, restored, sc, 2, position.TXID, nativeCommitFunc(func(ctx context.Context, sc cell.Scope, ep uint64, raw []byte) error {
		_, _, err := rep.Append(ctx, sc, ep, raw)
		return err
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if err := next.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.PutTx(ctx, "next", []byte("after recovery"), nil); err != nil {
		t.Fatal(err)
	}
	ticket, err := restored.CaptureTicket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if p, err := next.Wait(ctx, ticket); err != nil || p.Epoch != 2 || p.TXID != 4 {
		t.Fatalf("next proof=%+v err=%v", p, err)
	}
	final := filepath.Join(t.TempDir(), "final.sqlite")
	if _, err := (cellcapture.ImageRecovery{Replica: rep, Replay: func(context.Context, cell.Scope) error { return nil }, Verify: func(context.Context, cell.Scope) error { return nil }}).Recover(ctx, sc, final); err != nil {
		t.Fatal(err)
	}
	check, err := cellstore.Open(final)
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	if err := check.QueryRow(`SELECT count(*) FROM _cf_kv`).Scan(&rows); err != nil || rows != 4 {
		t.Fatalf("final recovered rows=%d err=%v", rows, err)
	}
}
