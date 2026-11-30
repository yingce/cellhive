package cellstore

import (
	"context"
	"testing"
	"time"

	"cellhive/internal/cell"
)

func TestCaptureReaderCannotBecomeAnUnobservedWriter(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Cell(t.Context(), cell.Scope{Namespace: "n", Class: "__kv__", ID: "one-writer"})
	if err != nil {
		t.Fatal(err)
	}
	pinCtx, cancelPin := context.WithCancel(t.Context())
	defer cancelPin()
	if err := c.AcquireReadLock(pinCtx); err != nil {
		t.Fatal(err)
	}
	cancelPin()
	if err := c.readTx.QueryRowContext(t.Context(), "SELECT 1").Scan(new(int)); err != nil {
		t.Fatalf("WAL pin ended with its opening request: %v", err)
	}
	defer c.ReleaseReadLock(t.Context())
	if _, err := c.readConn.ExecContext(t.Context(), `INSERT INTO _cf_kv(key,value,updated_ms) VALUES('unobserved',x'01',1)`); err == nil {
		t.Fatal("capture reader can write outside tracked writer connection")
	}
	if max := c.DB.Stats().MaxOpenConnections; max != 1 {
		t.Fatalf("main writer pool has %d connections, want exactly one", max)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := c.PutTx(ctx, "observed", []byte("value"), nil); err != nil {
		t.Fatalf("reader pin borrowed only writer: %v", err)
	}
}

func TestKVReadsWhileWriterIsInUse(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Open(t.Context(), cell.Scope{Namespace: "n", Class: "__kv__", ID: "reads"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Put(t.Context(), "k", []byte("before"), nil); err != nil {
		t.Fatal(err)
	}
	tx, err := c.DB.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE _cf_kv SET value=? WHERE key='k'", []byte("after")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if v, _, err := c.Get(ctx, "k"); err != nil || string(v) != "before" {
		t.Fatalf("get during write: %q, %v", v, err)
	}
	if rows, err := c.GetMany(ctx, []string{"k", "missing", "k"}); err != nil || len(rows) != 3 || string(rows[0].Value) != "before" || rows[1].Found || string(rows[2].Value) != "before" {
		t.Fatalf("batch during write: %+v, %v", rows, err)
	}
	if keys, err := c.List(ctx, "", "", 10); err != nil || len(keys) != 1 || keys[0] != "k" {
		t.Fatalf("list during write: %v, %v", keys, err)
	}
	if entries, err := c.ListMeta(ctx, "", "", 10); err != nil || len(entries) != 1 || entries[0].Key != "k" {
		t.Fatalf("list metadata during write: %v, %v", entries, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if v, _, err := c.Get(ctx, "k"); err != nil || string(v) != "after" {
		t.Fatalf("get after commit: %q, %v", v, err)
	}
	if _, err := c.kvReaders.ExecContext(ctx, "DELETE FROM _cf_kv"); err == nil {
		t.Fatal("KV reader accepted a write")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.kvReaders.PingContext(ctx); err == nil {
		t.Fatal("KV reader pool still open after cell close")
	}
}
