package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/config"
	"cellhive/internal/d1"
	"cellhive/internal/owner"
	"cellhive/internal/replica"
)

func TestDiskBudgetReclaimsNativeD1AndRestoresNextWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NativeSchema = true
	store.RecoverVerified = (cellcapture.ImageRecovery{Replica: rep, Verify: func(context.Context, cell.Scope) error { return nil }, Replay: func(context.Context, cell.Scope) error { return nil }}).Recover
	sc := d1.Scope("test", "big")
	om := &owner.Manager{B: b, NodeID: "n", Session: "s", OwnerTTL: time.Minute}
	o, err := om.Claim(ctx, sc, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	m := &cellcapture.Manager{Store: store, NativeCuts: true, AutoSnapshot: true, SnapshotMaxBytes: 1 << 20, Committer: epochTestCommitter{rep}, Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, o.Epoch, nil }}
	defer m.Stop()
	store.Drop = m.Drop
	database := d1.New(store)
	write := func(sql string) {
		t.Helper()
		if _, err := m.Ensure(ctx, sc); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(ctx, "test", "big", sql, nil); err != nil {
			t.Fatal(err)
		}
		c, err := store.Cell(ctx, sc)
		if err != nil {
			t.Fatal(err)
		}
		ticket, err := c.CaptureTicket(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.WaitTicket(ctx, sc, ticket); err != nil {
			t.Fatal(err)
		}
	}
	write("CREATE TABLE data (payload BLOB)")
	write("INSERT INTO data VALUES (zeroblob(2097152))")
	store.IdleTTL = time.Nanosecond
	if count := store.Sweep(ctx); count != 1 {
		t.Fatalf("idle evictions=%d", count)
	}
	path, err := store.Path(sc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	reclaimed := make(chan struct{}, 1)
	store.OnForget = func(cell.Scope) { reclaimed <- struct{}{} }
	loop, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runCellDiskLoop(loop, slog.Default(), store, om, rep, nil, config.Config{CellDiskMax: 1, CellDiskSweep: time.Millisecond}, &atomic.Bool{})
	}()
	defer func() { stop(); <-done }()
	select {
	case <-reclaimed:
	case <-ctx.Done():
		t.Fatal("disk janitor did not reclaim idle D1")
	}
	stop()
	<-done
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("database after reclaim: %v", err)
	}
	write("INSERT INTO data VALUES (zeroblob(1))")
	if err := store.Forget(ctx, sc); err != nil {
		t.Fatal(err)
	}
	result, err := database.Query(ctx, "test", "big", "SELECT sum(length(payload)) FROM data", nil)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(2097153) {
		t.Fatalf("restored result=%+v err=%v", result, err)
	}
}
