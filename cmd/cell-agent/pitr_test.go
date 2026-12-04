package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/ltx"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
	"cellhive/internal/replica"
	"cellhive/internal/upload"
)

type testPITRCommitter struct{ replica *replica.Manager }

func (c testPITRCommitter) Commit(ctx context.Context, sc cell.Scope, epoch uint64, raw []byte) error {
	_, _, err := c.replica.Append(ctx, sc, epoch, raw)
	return err
}

func TestPITRManualBookmarkCoversCommittedWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	objects, err := bucket.NewFSBucket(t.TempDir())
	check(err)
	rep := replica.New(objects)
	owners := &owner.Manager{B: objects, NodeID: "n", Session: "s", Role: cell.RoleCellAgent, OwnerTTL: time.Minute}
	sc := cell.Scope{Namespace: "demo", Class: "__d1__", ID: "physical"}
	claimed, err := owners.Claim(ctx, sc, time.Now())
	check(err)
	store, err := cellstore.New(t.TempDir())
	check(err)
	defer store.Close()
	capture := &cellcapture.Manager{
		Store: store, Committer: testPITRCommitter{rep}, AutoSnapshot: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, claimed.Epoch, nil },
	}
	defer capture.Stop()
	uploader := upload.New(rep, nil, 256, 1<<20, 30*time.Second)
	uploader.Start(ctx)
	defer func() { cancel(); uploader.Stop() }()
	archive := pitr.New(objects)
	publisher := pitrPublisher{archive: archive, replica: rep, owner: owners, store: store, capture: capture, uploader: uploader, node: "n"}
	if _, err := capture.Ensure(ctx, sc); err != nil {
		t.Fatal(err)
	}
	db, err := store.Cell(ctx, sc)
	check(err)
	check(db.Put(ctx, "value", []byte("before"), nil))
	check(publisher.sync(ctx, sc))
	first, _, err := archive.Cursor(ctx, sc)
	check(err)
	check(db.Put(ctx, "value", []byte("after"), nil))
	check(publisher.sync(ctx, sc))
	second, _, err := archive.Cursor(ctx, sc)
	check(err)
	if first.TXID >= second.TXID {
		t.Fatalf("cuts out of order: %v %v", first, second)
	}
	// The next durable batch may come from a host with a slower clock.
	ps, pages, _, err := db.SnapshotPages(ctx)
	check(err)
	lateCut := second.TXID + 1
	late, err := ltx.EncodeNativePages(ltx.NativeHeader{
		PageSize: ps, Commit: pages, MinTXID: lateCut, MaxTXID: lateCut,
		Timestamp: second.Time.Add(-time.Minute).UnixMilli(),
	}, nil)
	check(err)
	_, _, err = rep.Append(ctx, sc, claimed.Epoch, late)
	check(err)
	check(publisher.publish(ctx, sc, claimed.Epoch, 0, false))
	third, _, err := archive.Cursor(ctx, sc)
	check(err)
	if third.TXID != lateCut || third.Time.Before(second.Time) {
		t.Fatalf("clock rollback stalled the next batch: %v %v", second, third)
	}
	dest := filepath.Join(t.TempDir(), "restored.sqlite")
	check(archive.Restore(ctx, sc, first.Bookmark, dest))
	restored, err := cellstore.OpenAt(ctx, dest)
	check(err)
	defer restored.Close()
	got, _, err := restored.Get(ctx, "value")
	check(err)
	if string(got) != "before" {
		t.Fatalf("got %q", got)
	}
}
