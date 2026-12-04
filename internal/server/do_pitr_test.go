package server

import (
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/ltx"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
	"cellhive/internal/restore"
)

func TestDOPITRShardTakeoverAndHistoricalSQLite(t *testing.T) {
	s, _ := newTestServer(t)
	s.Cfg.D1PITR = true
	sc, shard := nativeTransferTarget(t, s, "Counter", "user-1")
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	runtimeA := &owner.Manager{B: s.Bucket, NodeID: "do-a", Session: "a1", Role: cell.RoleDORuntime, OwnerTTL: time.Minute}
	o, err := runtimeA.Claim(ctx, shard, time.Now())
	check(err)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "source.sqlite")
	db, err := cellstore.Open(dbPath)
	check(err)
	_, err = db.Exec("CREATE TABLE counter(value TEXT); INSERT INTO counter VALUES ('before')")
	check(err)
	check(db.Close())
	snapshotPath := filepath.Join(dir, "base.ltx")
	_, err = EncodeOfflineSnapshot(ctx, dbPath, snapshotPath, 1)
	check(err)
	base, err := os.ReadFile(snapshotPath)
	check(err)
	h, err := ltx.ValidateNative(base)
	check(err)
	_, _, err = s.Replica.Append(ctx, sc, o.Epoch, base)
	check(err)
	admin := s.AdminHandler()
	request := func(verb, route, tok, body string, want int) []byte {
		t.Helper()
		rr := adminDo(t, admin, verb, doPITRPath+route, tok, body)
		if rr.Code != want {
			t.Fatalf("%s %s = %d, want %d: %s", verb, route, rr.Code, want, rr.Body.String())
		}
		return rr.Body.Bytes()
	}
	q := "?scope=" + url.QueryEscape(sc.String())
	other := testNamespaceJWT(t, s, "tenant", "other")
	request("GET", "points"+q, other, "", 403)
	var before pitr.Point
	check(json.Unmarshal(request("POST", "enable"+q, "admin-tok", "", 200), &before))
	if before.TXID != 1 || before.Bookmark == "" {
		t.Fatal(before)
	}
	oldAuthority, err := s.doPITRAuthority(ctx, shard)
	check(err)
	check(runtimeA.Release(ctx, shard, o.Epoch))
	runtimeB := &owner.Manager{B: s.Bucket, NodeID: "do-b", Session: "b1", Role: cell.RoleDORuntime, OwnerTTL: time.Minute}
	next, err := runtimeB.Claim(ctx, shard, time.Now())
	check(err)
	archive := pitr.New(s.Bucket)
	prefix := ltx.NativeHeader{PageSize: h.PageSize, Commit: h.Commit}
	delta := func(lo, hi uint64, pages []ltx.WALPage) []byte {
		header := prefix
		header.MinTXID, header.MaxTXID = lo, hi
		header.Timestamp = time.Now().UnixMilli()
		raw, err := ltx.EncodeNativePages(header, pages)
		check(err)
		return raw
	}
	if _, err := archive.PublishOwned(ctx, sc, oldAuthority, [][]byte{delta(2, 2, nil)}, time.Now()); !errors.Is(err, owner.ErrNotOwner) {
		t.Fatalf("stale archive writer accepted: %v", err)
	}
	// A delayed old shard upload is still present under the old epoch.
	_, _, err = s.Replica.Append(ctx, sc, o.Epoch, delta(2, 99, nil))
	check(err)
	continuation := prefix
	continuation.MinTXID, continuation.MaxTXID, continuation.WALOffset = 2, 2, 32
	check(s.Replica.AppendContinuation(ctx, sc, next.Epoch, continuation))
	db, err = cellstore.Open(dbPath)
	check(err)
	_, err = db.Exec("UPDATE counter SET value='after'")
	check(err)
	check(db.Close())
	afterPath := filepath.Join(dir, "after.ltx")
	_, err = EncodeOfflineSnapshot(ctx, dbPath, afterPath, 3)
	check(err)
	rawAfter, err := os.ReadFile(afterPath)
	check(err)
	idx, err := restore.IndexChain([][]byte{rawAfter})
	check(err)
	var pages []ltx.WALPage
	for pg := uint32(1); pg <= idx.Commit; pg++ {
		data, err := idx.Page(pg)
		check(err)
		pages = append(pages, ltx.WALPage{PageNo: pg, Data: data})
	}
	_, _, err = s.Replica.Append(ctx, sc, next.Epoch, delta(3, 3, pages))
	check(err)
	check(s.SyncDOPITR(ctx, sc))
	var after pitr.Point
	check(json.Unmarshal(request("POST", "bookmark"+q, "admin-tok", "", 200), &after))
	if after.TXID != 3 {
		t.Fatalf("unexpected post-takeover point: %v", after)
	}
	for _, tt := range []struct {
		point pitr.Point
		want  string
	}{{before, "before"}, {after, "after"}} {
		raw := request("POST", "restore"+q, "admin-tok", `{"bookmark":"`+tt.point.Bookmark+`"}`, 200)
		path := filepath.Join(dir, tt.want+".sqlite")
		check(os.WriteFile(path, raw, 0600))
		copy, err := cellstore.Open(path)
		check(err)
		var value string
		check(copy.QueryRow("SELECT value FROM counter").Scan(&value))
		check(copy.Close())
		if value != tt.want {
			t.Fatalf("bookmark %d restored %q, want %q", tt.point.TXID, value, tt.want)
		}
	}
}
