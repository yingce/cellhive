package cellstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/wal"
)

func TestPutGetDelete(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "main"}
	c, err := s.Open(ctx, sc)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()

	if err := c.Put(ctx, "alice", []byte("1"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	v, _, err := c.Get(ctx, "alice")
	if err != nil || string(v) != "1" {
		t.Fatalf("get = %q, %v", v, err)
	}
	if err := c.Put(ctx, "alice", []byte("2"), []byte("m")); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	v, m, _ := c.Get(ctx, "alice")
	if string(v) != "2" || string(m) != "m" {
		t.Fatalf("overwrite get = %q/%q", v, m)
	}
	if err := c.Delete(ctx, "alice"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, _, err := c.Get(ctx, "alice"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
}

func TestTxIDIncreases(t *testing.T) {
	ctx := context.Background()
	s, _ := New(t.TempDir())
	c, _ := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "a"})
	defer c.Close()
	before, _ := c.TxID(ctx)
	_ = c.Put(ctx, "k", []byte("v"), nil)
	after, _ := c.TxID(ctx)
	if after <= before {
		t.Fatalf("txid did not increase: %d -> %d", before, after)
	}
}

func TestPutTxAtomic(t *testing.T) {
	ctx := context.Background()
	s, _ := New(t.TempDir())
	c, _ := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "atomic"})
	defer c.Close()

	beforeTxID, err := c.TxID(ctx)
	if err != nil {
		t.Fatalf("txid before: %v", err)
	}
	beforeWAL, err := wal.Read(c.WALPath())
	if err != nil {
		t.Fatalf("wal before: %v", err)
	}

	txid, err := c.PutTx(ctx, "k", []byte("v"), []byte("m"))
	if err != nil {
		t.Fatalf("put tx: %v", err)
	}
	if txid != beforeTxID+1 {
		t.Fatalf("returned txid = %d, want %d", txid, beforeTxID+1)
	}
	afterTxID, _ := c.TxID(ctx)
	if afterTxID != txid {
		t.Fatalf("stored txid = %d, want %d", afterTxID, txid)
	}
	afterWAL, err := wal.Read(c.WALPath())
	if err != nil {
		t.Fatalf("wal after: %v", err)
	}
	if got := afterWAL.CommitCount - beforeWAL.CommitCount; got != 1 {
		t.Fatalf("WAL commits added = %d, want 1", got)
	}
}

func TestWALAutoCheckpointDisabled(t *testing.T) {
	ctx := context.Background()
	s, _ := New(t.TempDir())
	c, _ := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "checkpoint"})
	defer c.Close()
	var pages int
	if err := c.DB.QueryRowContext(ctx, `PRAGMA wal_autocheckpoint`).Scan(&pages); err != nil {
		t.Fatalf("pragma: %v", err)
	}
	if pages != 0 {
		t.Fatalf("wal_autocheckpoint = %d, want 0", pages)
	}
}

func TestOpenAtUsesNormalSynchronousMode(t *testing.T) {
	ctx := context.Background()
	c, err := OpenAt(ctx, filepath.Join(t.TempDir(), "bench.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	var mode int
	if err := c.DB.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&mode); err != nil {
		t.Fatalf("pragma: %v", err)
	}
	if mode != 1 {
		t.Fatalf("synchronous = %d, want NORMAL (1)", mode)
	}
}

func TestOpenAtSupportsKVWrites(t *testing.T) {
	ctx := context.Background()
	c, err := OpenAt(ctx, filepath.Join(t.TempDir(), "restored.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer c.Close()
	if _, err := c.PutTx(ctx, "k", []byte("v"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	value, _, err := c.Get(ctx, "k")
	if err != nil || string(value) != "v" {
		t.Fatalf("get = %q, %v", value, err)
	}
}

func TestScanPrefix(t *testing.T) {
	ctx := context.Background()
	s, _ := New(t.TempDir())
	c, _ := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "b"})
	defer c.Close()
	_ = c.Put(ctx, "user:1", []byte("a"), nil)
	_ = c.Put(ctx, "user:2", []byte("b"), nil)
	_ = c.Put(ctx, "other", []byte("c"), nil)
	var n int
	_ = c.Scan(ctx, "user:", func(string, []byte, []byte) error { n++; return nil })
	if n != 2 {
		t.Fatalf("scan count = %d, want 2", n)
	}
}

func TestSnapshot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, _ := New(dir)
	c, _ := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__d1__", ID: "db"})
	defer c.Close()
	_ = c.Put(ctx, "k", []byte("v"), nil)

	dest := filepath.Join(dir, "snap", "copy.db")
	if err := c.Snapshot(ctx, dest); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	info, err := os.Stat(dest)
	if err != nil || info.Size() == 0 {
		t.Fatalf("snapshot missing/empty: %v", err)
	}

	// The snapshot must open as an independent database with the same data.
	restored, err := OpenAt(ctx, dest)
	if err != nil {
		t.Fatalf("open snapshot: %v", err)
	}
	defer restored.Close()
	v, _, err := restored.Get(ctx, "k")
	if err != nil || !bytes.Equal(v, []byte("v")) {
		t.Fatalf("restored get = %q, %v", v, err)
	}
}

func BenchmarkPutTx(b *testing.B) {
	ctx := context.Background()
	s, err := New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	c, err := s.Open(ctx, cell.Scope{Namespace: "bench", Class: "__kv__", ID: "puttx"})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	value := bytes.Repeat([]byte("x"), 64)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.PutTx(ctx, "hot", value, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRawUpsert(b *testing.B) {
	ctx := context.Background()
	s, err := New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	c, err := s.Open(ctx, cell.Scope{Namespace: "bench", Class: "__kv__", ID: "raw"})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	value := bytes.Repeat([]byte("x"), 64)
	const upsert = `INSERT INTO _cf_kv(key,value,meta,updated_ms) VALUES('hot',?,?,0)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value,meta=excluded.meta`
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tx, err := c.DB.BeginTx(ctx, nil)
			if err == nil {
				_, err = tx.ExecContext(ctx, upsert, value, []byte(nil))
			}
			if err == nil {
				err = tx.Commit()
			} else if tx != nil {
				_ = tx.Rollback()
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRawUpsertPrepared(b *testing.B) {
	ctx := context.Background()
	s, err := New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	c, err := s.Open(ctx, cell.Scope{Namespace: "bench", Class: "__kv__", ID: "rawprep"})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	stmt, err := c.DB.PrepareContext(ctx, `INSERT INTO _cf_kv(key,value,meta,updated_ms) VALUES('hot',?,?,0)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value,meta=excluded.meta`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	value := bytes.Repeat([]byte("x"), 64)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tx, err := c.DB.BeginTx(ctx, nil)
			if err == nil {
				_, err = tx.StmtContext(ctx, stmt).ExecContext(ctx, value, []byte(nil))
			}
			if err == nil {
				err = tx.Commit()
			} else if tx != nil {
				_ = tx.Rollback()
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestCellCachesAndReopensAfterClose(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "kv"}

	c1, err := s.Cell(ctx, sc)
	if err != nil {
		t.Fatalf("cell: %v", err)
	}
	c2, err := s.Cell(ctx, sc)
	if err != nil {
		t.Fatalf("cell: %v", err)
	}
	if c1 != c2 {
		t.Fatalf("same scope must return the cached cell")
	}
	if err := c1.Put(ctx, "k", []byte("v"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}

	c3, err := s.Cell(ctx, cell.Scope{Namespace: "demo", Class: "__kv__", ID: "other"})
	if err != nil {
		t.Fatalf("cell: %v", err)
	}
	if c3 == c1 {
		t.Fatalf("distinct scopes must not share a cell")
	}

	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	c4, err := s.Cell(ctx, sc)
	if err != nil {
		t.Fatalf("cell after close: %v", err)
	}
	if c4 == c1 {
		t.Fatalf("expected a fresh handle after Close")
	}
	v, _, err := c4.Get(ctx, "k")
	if err != nil || string(v) != "v" {
		t.Fatalf("get after reopen = %q, %v", v, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestCellConcurrentOpenAndPut(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "kv"}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := s.Cell(ctx, sc)
			if err != nil {
				t.Errorf("cell: %v", err)
				return
			}
			if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte("v"), nil); err != nil {
				t.Errorf("put: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// TestPrefixScanHighByteKeys is the regression for the prefix+"\xff" upper bound:
// keys whose first byte after the prefix is 0xff used to fall outside the range.
func TestPrefixScanHighByteKeys(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer s.Close()
	c, err := s.Cell(ctx, cell.Scope{Namespace: "acme", Class: "__kv__", ID: "prefix"})
	if err != nil {
		t.Fatalf("cell: %v", err)
	}
	all := []string{"p", "pa", "p\xff", "p\xff\x00", "p\xff\xff", "q", "\xff", "\xff\x00", "\xffz"}
	for _, k := range all {
		if err := c.Put(ctx, k, []byte("v"), nil); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
	}

	assertKeys := func(label string, got, want []string) {
		t.Helper()
		sort.Strings(want)
		if len(got) != len(want) {
			t.Fatalf("%s = %q, want %q", label, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s = %q, want %q", label, got, want)
			}
		}
	}

	got, err := c.List(ctx, "p", "", 100)
	if err != nil {
		t.Fatalf("list p: %v", err)
	}
	assertKeys("list p", got, []string{"p", "pa", "p\xff", "p\xff\x00", "p\xff\xff"})

	meta, err := c.ListMeta(ctx, "p", "", 100)
	if err != nil {
		t.Fatalf("listmeta p: %v", err)
	}
	mk := make([]string, len(meta))
	for i, e := range meta {
		mk[i] = e.Key
	}
	assertKeys("listmeta p", mk, []string{"p", "pa", "p\xff", "p\xff\x00", "p\xff\xff"})

	// A prefix that is all 0xff has no finite upper bound and must still scan.
	gotFF, err := c.List(ctx, "\xff", "", 100)
	if err != nil {
		t.Fatalf("list ff: %v", err)
	}
	assertKeys("list ff", gotFF, []string{"\xff", "\xff\x00", "\xffz"})

	st, err := c.KVStats(ctx, KVStatsOptions{Prefix: "p", Exact: true})
	if err != nil {
		t.Fatalf("kv stats: %v", err)
	}
	if st.Keys != 5 {
		t.Fatalf("kv stats keys = %d, want 5", st.Keys)
	}
}

// TestForgetDoesNotHoldOpenWhileWaiting is the regression for the
// Forget/openMu deadlock: Forget must not hold openMu while waiting for busy
// requests, because a busy request may itself need openMu to open a cell.
// Cell/Forget still serialize through the evicting gate and openMu around the
// unlink/close window.
func TestForgetDoesNotHoldOpenWhileWaiting(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer s.Close()
	sc := cell.Scope{Namespace: "acme", Class: "__kv__", ID: "race"}
	c, err := s.Open(ctx, sc)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := c.Put(ctx, "k", []byte("v"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	freeDuringVerify := false
	if err := s.ForgetWithVerify(ctx, sc, func() error {
		freeDuringVerify = s.openMu.TryLock()
		if freeDuringVerify {
			s.openMu.Unlock()
		}
		return nil
	}); err != nil {
		t.Fatalf("forget: %v", err)
	}
	if !freeDuringVerify {
		t.Fatalf("Forget held openMu while waiting for busy requests")
	}
	if _, err := s.Open(ctx, sc); err != nil {
		t.Fatalf("reopen after forget: %v", err)
	}
}

// TestEvictionsDoNotBlockOtherScopes guards the removal of the global eviction
// lock: a slow Drop/Close for one cell must not block invalidating another.
func TestEvictionsDoNotBlockOtherScopes(t *testing.T) {
	ctx := context.Background()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a := cell.Scope{Namespace: "acme", Class: "__kv__", ID: "a"}
	b := cell.Scope{Namespace: "acme", Class: "__kv__", ID: "b"}
	if _, err := s.Cell(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Cell(ctx, b); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	s.Drop = func(_ context.Context, sc cell.Scope) error {
		if sc.ID == "a" {
			close(started)
			<-release
		}
		return nil
	}
	aDone := make(chan error, 1)
	go func() { aDone <- s.Invalidate(ctx, a) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("scope a eviction never reached Drop")
	}
	bDone := make(chan error, 1)
	go func() { bDone <- s.Invalidate(ctx, b) }()
	select {
	case err := <-bDone:
		if err != nil {
			t.Fatalf("scope b eviction: %v", err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("scope b eviction blocked by scope a")
	}
	close(release)
	if err := <-aDone; err != nil {
		t.Fatalf("scope a eviction: %v", err)
	}
}
