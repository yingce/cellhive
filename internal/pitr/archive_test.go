package pitr

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/restore"
)

func fixture(t *testing.T, value string, lo, hi uint64) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE t(v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("INSERT INTO t VALUES (?)", value); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ps := 4096
	var pages []ltx.WALPage
	for i := 0; i < len(raw); i += ps {
		pages = append(pages, ltx.WALPage{PageNo: uint32(i/ps + 1), Data: raw[i : i+ps]})
	}
	out, err := ltx.EncodeNativePages(ltx.NativeHeader{Flags: 2, MinTXID: lo, MaxTXID: hi, Commit: uint32(len(pages)), PageSize: uint32(ps)}, pages)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestArchive(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	ctx := context.Background()
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	base := fixture(t, "old", 1, 3)
	d := fixture(t, "new", 4, 6)
	ts := time.Now().UTC().Add(-time.Hour)
	p, err := a.Publish(ctx, s, 1, [][]byte{base}, ts)
	if err != nil {
		t.Fatal(err)
	}
	q, err := a.Publish(ctx, s, 2, [][]byte{base, d}, ts.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if q.TXID != 6 {
		t.Fatal(q)
	}
	got, err := a.Resolve(ctx, s, ts.Add(time.Second))
	if err != nil || got != p {
		t.Fatal(got, err)
	}
	for _, tc := range []struct {
		p Point
		v string
	}{{p, "old"}, {q, "new"}} {
		dest := filepath.Join(t.TempDir(), "db")
		if err := a.Restore(ctx, s, tc.p.Bookmark, dest); err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite3", dest)
		if err != nil {
			t.Fatal(err)
		}
		var v string
		err = db.QueryRow("SELECT v FROM t").Scan(&v)
		db.Close()
		if err != nil || v != tc.v {
			t.Fatal(v, err)
		}
	}
	fork := fixture(t, "fork", 1, 6)
	if _, err := a.Publish(ctx, s, 3, [][]byte{fork, fixture(t, "later", 7, 7)}, ts.Add(time.Hour)); err == nil {
		t.Fatal("accepted unrelated history")
	}
	if _, err := a.Publish(ctx, s, 1, [][]byte{base, d}, ts); err == nil {
		t.Fatal("accepted fenced writer")
	}
	s.ID = "other"
	if _, err = a.Lookup(ctx, s, p.Bookmark); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestArchiveReachabilityAndWindow(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	now := time.Now().UTC()
	a.now = func() time.Time { return now }
	ctx := t.Context()
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	base := fixture(t, "base", 1, 1)
	next := fixture(t, "next", 2, 2)
	start := now.Add(-Retention)
	p, err := a.Publish(ctx, s, 1, [][]byte{base}, start)
	if err != nil {
		t.Fatal(err)
	}
	q, err := a.Publish(ctx, s, 1, [][]byte{base, next}, now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := a.Publish(ctx, s, 2, [][]byte{base, next}, now)
	if err != nil || duplicate != q {
		t.Fatal(duplicate, err)
	}
	list, err := a.List(ctx, s, q.Bookmark, 1)
	if err != nil || len(list) != 1 || list[0] != p {
		t.Fatal(list, err)
	}
	now = now.Add(time.Nanosecond)
	if _, err = a.Lookup(ctx, s, p.Bookmark); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	err = a.Restore(ctx, s, q.Bookmark, filepath.Join(t.TempDir(), "db"))
	if err != nil {
		t.Fatal(err)
	}
	// Two candidates stage against the same head. Only the CAS winner is visible.
	fork := fixture(t, "unpublished", 3, 3)
	done := errors.New("fenced")
	_, err = a.PublishChecked(ctx, s, 2, [][]byte{base, next, fork}, now, func(context.Context) error { return done })
	if !errors.Is(err, done) {
		t.Fatal(err)
	}
	dir, _ := scopeDir(s)
	keys, err := a.objects.ListPrefix(ctx, dir+"index/")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 {
		t.Fatalf("expected staged index, got %q", keys)
	}
	for _, key := range keys {
		id := strings.TrimSuffix(filepath.Base(key), ".json")
		if id == q.Bookmark || id == p.Bookmark {
			continue
		}
		if _, err = a.Lookup(ctx, s, id); !errors.Is(err, ErrNotFound) {
			t.Fatal("unpublished index reachable", err)
		}
	}
	_, err = a.PublishChecked(ctx, s, 2, [][]byte{base, next, fork}, now, func(context.Context) error {
		_, err := a.Publish(ctx, s, 3, [][]byte{base, next, fixture(t, "winner", 3, 3)}, now)
		return err
	})
	if !errors.Is(err, bucket.ErrPrecondition) {
		t.Fatalf("stale publish returned %v", err)
	}
}

func TestArchiveRestoreRejectsCorruption(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	ctx := t.Context()
	base := fixture(t, "base", 1, 1)
	p, err := a.Publish(ctx, s, 1, [][]byte{base}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dir, _ := scopeDir(s)
	if _, err = a.objects.Put(ctx, dir+"data/"+digest(base)+".ltx", []byte("damaged")); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "db")
	if err = os.WriteFile(dest, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = a.Restore(ctx, s, p.Bookmark, dest); err == nil {
		t.Fatal("accepted corrupt data")
	}
	raw, err := os.ReadFile(dest)
	if string(raw) != "existing" || err != nil {
		t.Fatal(string(raw), err)
	}
}

func TestArchiveIncrementalAndExpiredCursor(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	ctx := t.Context()
	ts := time.Now().UTC().Add(-Retention - time.Hour)
	old, err := a.Publish(ctx, s, 1, [][]byte{fixture(t, "base", 1, 1)}, ts)
	if err != nil {
		t.Fatal(err)
	}
	p, e, err := a.Cursor(ctx, s)
	if err != nil || e.Epoch != 1 || p != old {
		t.Fatal(p, e, err)
	}
	delta := fixture(t, "delta", 2, 2)
	if _, err = a.Publish(ctx, s, 2, [][]byte{delta}, time.Now()); err == nil {
		t.Fatal("cross epoch naked continuation accepted")
	}
	next, err := a.Publish(ctx, s, 1, [][]byte{delta}, time.Now())
	if err != nil || next.TXID != 2 {
		t.Fatal(next, err)
	}
}

func TestArchiveRefreshExpiredUnchangedCut(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	now := time.Now().UTC()
	a.now = func() time.Time { return now }
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "quiet"}
	raw := [][]byte{fixture(t, "unchanged", 1, 1)}
	old, err := a.Publish(t.Context(), s, 1, raw, now)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(Retention + time.Second)
	fresh, err := a.Publish(t.Context(), s, 1, raw, now)
	if err != nil || fresh.Bookmark == old.Bookmark || fresh.TXID != old.TXID || !fresh.Time.Equal(now) {
		t.Fatalf("renewed point %+v, err %v", fresh, err)
	}
	if _, err := a.Lookup(t.Context(), s, old.Bookmark); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired bookmark: %v", err)
	}
}

func TestCompactedArchiveAndEquivalentInheritance(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	s := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	ctx := t.Context()
	base := fixture(t, "value", 1, 1)
	hdr, _, err := ltx.DecodeNativePages(base)
	if err != nil {
		t.Fatal(err)
	}
	raws := [][]byte{base}
	for tx := uint64(2); tx <= 65; tx++ {
		hdr.MinTXID, hdr.MaxTXID = tx, tx
		d, err := ltx.EncodeNativePages(hdr, nil)
		if err != nil {
			t.Fatal(err)
		}
		raws = append(raws, d)
	}
	p, err := a.Publish(ctx, s, 1, raws, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	m, err := a.lookup(ctx, s, p.Bookmark)
	if err != nil || len(m.Blobs) != 1 {
		t.Fatal(len(m.Blobs), err)
	}
	// The same SQLite image encoded as another native LTX at the exact cut is
	// sufficient proof to continue under a newer owner.
	other := fixture(t, "value", 1, 65)
	p, err = a.Publish(ctx, s, 2, [][]byte{other, fixture(t, "new", 66, 66)}, time.Now())
	if err != nil || p.TXID != 66 {
		t.Fatal(p, err)
	}
}

func TestSQLiteIntegrityCheckedBeforeRename(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	scope := cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"}
	raw := fixture(t, "value", 1, 1)
	h, pages, err := ltx.DecodeNativePages(raw)
	if err != nil {
		t.Fatal(err)
	}
	copy(pages[0].Data, []byte("broken SQLite"))
	raw, err = ltx.EncodeNativePages(h, pages)
	if err != nil {
		t.Fatal(err)
	}
	point, err := a.Publish(t.Context(), scope, 1, [][]byte{raw}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "out")
	err = a.Restore(t.Context(), scope, point.Bookmark, dest)
	if err == nil {
		t.Fatal("invalid SQLite restored")
	}
	if _, err = os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestArchiveRejectsReusedEpochWithDifferentOwnerSession(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	sc := cell.Scope{Namespace: "n", Class: "__d1__", ID: "reuse"}
	base := fixture(t, "base", 1, 1)
	first, err := a.publish(t.Context(), sc, Writer{Epoch: 7, Session: "old"}, [][]byte{base}, time.Now(), a.testConfirm(nil))
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.publish(t.Context(), sc, Writer{Epoch: 7, Session: "reused"}, [][]byte{fixture(t, "other branch", 2, 2)}, time.Now(), a.testConfirm(nil))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("reused epoch was not fenced: %v", err)
	}
	p, writer, err := a.Cursor(t.Context(), sc)
	if err != nil || p != first || writer.Session != "old" {
		t.Fatalf("head changed: %+v %+v %v", p, writer, err)
	}
}

func (a *Archive) Publish(ctx context.Context, sc cell.Scope, epoch uint64, raws [][]byte, at time.Time) (Point, error) {
	return a.PublishChecked(ctx, sc, epoch, raws, at, func(context.Context) error { return nil })
}

func (a *Archive) PublishChecked(ctx context.Context, sc cell.Scope, epoch uint64, raws [][]byte, at time.Time, verify func(context.Context) error) (Point, error) {
	return a.publish(ctx, sc, Writer{Epoch: epoch, Session: "test"}, raws, at, a.testConfirm(verify))
}

func (a *Archive) testConfirm(verify func(context.Context) error) func(context.Context, string, string, head) error {
	return func(ctx context.Context, dir, version string, next head) error {
		if verify != nil {
			if err := verify(ctx); err != nil {
				return err
			}
		}
		_, err := a.writeHead(ctx, dir, next, version)
		return err
	}
}

func TestArchiveStagesBeforeCheckingOwner(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	ctx := t.Context()
	sc := cell.Scope{Namespace: "n", Class: "__d1__", ID: "pending"}
	base := fixture(t, "base", 1, 1)
	first, err := a.Publish(ctx, sc, 1, [][]byte{base}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dir, err := scopeDir(sc)
	if err != nil {
		t.Fatal(err)
	}
	_, originalVersion, err := a.readHead(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	delta := fixture(t, "stale", 2, 2)
	_, err = a.PublishChecked(ctx, sc, 1, [][]byte{delta}, time.Now(), func(ctx context.Context) error {
		staged, version, err := a.readHead(ctx, dir)
		if err != nil {
			t.Fatal(err)
		}
		if version != originalVersion || staged.Latest != first.Bookmark {
			t.Fatalf("candidate visible before authorization: head=%+v changed=%t", staged, version != originalVersion)
		}
		return ErrConflict
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("stale publication: %v", err)
	}
	latest, _, err := a.Cursor(ctx, sc)
	if err != nil || latest != first {
		t.Fatalf("visible cut changed after rejected publication: %+v %v", latest, err)
	}
}

func TestArchiveOldPointLookupIsSublinear(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a := New(b)
	ctx := t.Context()
	scope := cell.Scope{Namespace: "review", Class: "__d1__", ID: "busy"}
	now := time.Now().UTC()
	const count = 1024
	start := now.Add(-count * 30 * time.Second)
	first, err := a.Publish(ctx, scope, 1, [][]byte{fixture(t, "base", 1, 1)}, start)
	if err != nil {
		t.Fatal(err)
	}
	var second Point
	for tx := uint64(2); tx <= count; tx++ {
		raw, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 4096, Commit: 2, MinTXID: tx, MaxTXID: tx}, nil)
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.Publish(ctx, scope, 1, [][]byte{raw}, start.Add(time.Duration(tx-1)*30*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if tx == 2 {
			second = p
		}
	}
	before := b.Stats()["get"]
	got, err := a.Lookup(ctx, scope, first.Bookmark)
	if err != nil || got != first {
		t.Fatalf("lookup=%+v err=%v", got, err)
	}
	lookupReads := b.Stats()["get"] - before
	before = b.Stats()["get"]
	got, err = a.Resolve(ctx, scope, first.Time.Add(time.Second))
	if err != nil || got != first {
		t.Fatalf("resolve=%+v err=%v", got, err)
	}
	resolveReads := b.Stats()["get"] - before
	before = b.Stats()["get"]
	page, err := a.List(ctx, scope, second.Bookmark, 1)
	if err != nil || len(page) != 1 || page[0] != first {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	listReads := b.Stats()["get"] - before
	t.Logf("%d points: bookmark=%d time=%d page=%d GETs", count, lookupReads, resolveReads, listReads)
	if lookupReads > 32 || resolveReads > 32 || listReads > 32 {
		t.Fatal("deep history lookup exceeded GET budget")
	}
}

func TestArchiveOldFormatBookmarkRemainsReachable(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	ctx := t.Context()
	a := New(b)
	scope := cell.Scope{Namespace: "n", Class: "__d1__", ID: "legacy"}
	dir, err := scopeDir(scope)
	check(err)
	base := fixture(t, "legacy", 1, 1)
	index, err := restore.IndexChain([][]byte{base})
	check(err)
	image, err := imageDigest(ctx, index)
	check(err)
	blob := digest(base)
	check(a.store(ctx, dir+"data/"+blob+".ltx", base))
	at := time.Now().UTC().Add(-time.Hour)
	raw, err := json.Marshal(manifest{Scope: scope.String(), TXID: 1, Time: at, Blobs: []string{blob}, Image: image})
	check(err)
	id := digest(raw)
	check(a.store(ctx, dir+"index/"+id+".json", raw))
	_, err = a.writeHead(ctx, dir, head{Writer: Writer{Epoch: 1, Session: "test"}, Latest: id}, "")
	check(err)
	for tx := uint64(2); tx <= 8; tx++ {
		delta, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 4096, Commit: 2, MinTXID: tx, MaxTXID: tx}, nil)
		check(err)
		_, err = a.Publish(ctx, scope, 1, [][]byte{delta}, at.Add(time.Duration(tx)*time.Minute))
		check(err)
	}
	point, err := a.Lookup(ctx, scope, id)
	check(err)
	if point.Bookmark != id || point.TXID != 1 {
		t.Fatal(point)
	}
	resolved, err := a.Resolve(ctx, scope, at)
	check(err)
	if resolved != point {
		t.Fatalf("resolved legacy bookmark=%+v", resolved)
	}
	check(a.Restore(ctx, scope, id, filepath.Join(t.TempDir(), "restored.sqlite")))
}
