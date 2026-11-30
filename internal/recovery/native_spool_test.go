package recovery_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/replica"
	"cellhive/internal/sqlcapture"
	"cellhive/internal/upload"
)

func TestNativeColdActivationWaitsForActualSpoolReplay(t *testing.T) {
	ctx := t.Context()
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	spoolDir := t.TempDir()
	spool, err := upload.OpenSpool(spoolDir, 100)
	if err != nil {
		t.Fatal(err)
	}
	old := upload.New(rep, nil, 64, 1<<20, time.Hour)
	old.SetSpool(spool)
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NativeSchema = true
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "spool-restart"}
	c, err := store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	n, err := sqlcapture.NewNative(ctx, c, sc, 1, 0, nativeCommitFunc(old.EnqueueSpool))
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(ctx, "acked", []byte("only in spool"), nil); err != nil {
		t.Fatal(err)
	}
	ticket, err := c.CaptureTicket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Wait(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	n.Close()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if keys, err := rep.ListSegments(ctx, sc, 1); err != nil || len(keys) != 0 {
		t.Fatalf("fixture uploaded early: %v %v", keys, err)
	}
	startup := upload.New(rep, nil, 64, 1<<20, time.Hour)
	reopenedSpool, err := upload.OpenSpool(spoolDir, 100)
	if err != nil {
		t.Fatal(err)
	}
	startup.SetSpool(reopenedSpool)
	entered, release := make(chan struct{}), make(chan struct{})
	r := cellcapture.ImageRecovery{Replica: rep, Verify: func(context.Context, cell.Scope) error { return nil }, Replay: func(ctx context.Context, _ cell.Scope) error {
		close(entered)
		<-release
		return startup.ReplaySpool(ctx)
	}}
	restarted, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	restarted.NativeSchema = true
	restarted.RecoverVerified = r.Recover
	path, err := restarted.Path(sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("preserve until accepted spool is replayed"), 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := restarted.Cell(ctx, sc); done <- err }()
	<-entered
	if raw, err := os.ReadFile(path); err != nil || string(raw) != "preserve until accepted spool is replayed" {
		t.Fatalf("hydrated before startup recovery: %q %v", raw, err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	result, err := restarted.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	var value string
	if err := result.DB.QueryRow(`SELECT value FROM _cf_kv WHERE key='acked'`).Scan(&value); err != nil || value != "only in spool" {
		t.Fatalf("recovered spool row=%q err=%v", value, err)
	}
	if p := result.RecoveryPosition(); p.Epoch != 1 || p.TXID != 2 {
		t.Fatalf("spool position=%+v", p)
	}
}
