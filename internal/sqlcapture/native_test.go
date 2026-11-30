package sqlcapture

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/restore"
)

type nativeRecorder struct {
	segments [][]byte
	attempts [][]byte
	fail     bool
}

func (r *nativeRecorder) Commit(_ context.Context, _ cell.Scope, _ uint64, b []byte) error {
	r.attempts = append(r.attempts, bytes.Clone(b))
	if r.fail {
		return errors.New("lost ack")
	}
	r.segments = append(r.segments, bytes.Clone(b))
	return nil
}

func TestNativeCaptureBatchesSQLWithoutMetadataWrites(t *testing.T) {
	s, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "native"}
	c, err := s.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	var metadata string
	if err := c.DB.QueryRow(`SELECT v FROM _cf_cell_meta WHERE k='txid'`).Scan(&metadata); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.Exec(`CREATE TABLE txid_update_audit(n INTEGER); CREATE TRIGGER audit_txid_update AFTER UPDATE ON _cf_cell_meta WHEN NEW.k='txid' BEGIN INSERT INTO txid_update_audit VALUES(1); END`); err != nil {
		t.Fatal(err)
	}
	r := &nativeRecorder{}
	n, err := NewNative(t.Context(), c, sc, 4, 0, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"one", "two", "three"} {
		if _, err := c.PutTx(t.Context(), key, []byte(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Tx(t.Context(), func(*sql.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ticket, err := c.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	position, err := n.Wait(t.Context(), ticket)
	if err != nil || position != (cell.LTXPosition{Epoch: 4, TXID: 2}) {
		t.Fatalf("position=%+v err=%v", position, err)
	}
	var after string
	if err := c.DB.QueryRow(`SELECT v FROM _cf_cell_meta WHERE k='txid'`).Scan(&after); err != nil || after != metadata {
		t.Fatalf("business changed metadata %q -> %q err=%v", metadata, after, err)
	}
	var updates int
	if err := c.DB.QueryRow(`SELECT count(*) FROM txid_update_audit`).Scan(&updates); err != nil || updates != 0 {
		t.Fatalf("actual business metadata UPDATE statements=%d err=%v", updates, err)
	}
	late, err := c.CaptureTicket(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, err := n.Wait(t.Context(), late); err != nil || got != position {
		t.Fatalf("late noop=%+v err=%v", got, err)
	}
	if len(r.segments) != 2 {
		t.Fatalf("3 SQL commits plus noop emitted %d segments", len(r.segments))
	}
	path := filepath.Join(t.TempDir(), "restore.db")
	if _, err := restore.ApplyFile(path, r.segments); err != nil {
		t.Fatal(err)
	}
	db, err := cellstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM _cf_kv`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("restored rows=%d err=%v", count, err)
	}
}

func TestNativeCaptureRetryRotationAndRestart(t *testing.T) {
	s, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.NativeSchema = true
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "retry"}
	c, err := s.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	r := &nativeRecorder{}
	n, err := NewNative(t.Context(), c, sc, 5, 0, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "first", []byte("one"), nil); err != nil {
		t.Fatal(err)
	}
	first, _ := c.CaptureTicket(t.Context())
	r.fail = true
	if err := n.Poll(t.Context()); err == nil {
		t.Fatal("accepted lost ack")
	}
	attempt := bytes.Clone(r.attempts[len(r.attempts)-1])
	if _, err := c.PutTx(t.Context(), "second", []byte("two"), nil); err != nil {
		t.Fatal(err)
	}
	second, _ := c.CaptureTicket(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	if _, err := n.Wait(ctx, second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("failed proof credited new ticket: %v", err)
	}
	cancel()
	if err := n.Poll(t.Context()); err == nil {
		t.Fatal("retry accepted lost ack")
	}
	if !bytes.Equal(attempt, r.attempts[len(r.attempts)-1]) {
		t.Fatal("retry reencoded immutable native bytes")
	}
	r.fail = false
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	p1, err := n.Wait(t.Context(), first)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := n.Wait(t.Context(), second)
	if err != nil {
		t.Fatal(err)
	}
	if p1.TXID != 2 || p2.TXID != 3 {
		t.Fatalf("coverage conflated pending/new groups: %+v %+v", p1, p2)
	}
	if err := n.Checkpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "rotated", []byte("three"), nil); err != nil {
		t.Fatal(err)
	}
	ticket, _ := c.CaptureTicket(t.Context())
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	p3, err := n.Wait(t.Context(), ticket)
	if err != nil || p3.TXID != 4 {
		t.Fatalf("rotation=%+v err=%v", p3, err)
	}
	path := filepath.Join(t.TempDir(), "restarted.db")
	if _, err := restore.ApplyFile(path, r.segments); err != nil {
		t.Fatal(err)
	}
	reopened, err := cellstore.OpenAt(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	r2 := &nativeRecorder{}
	n2, err := NewNative(t.Context(), reopened, sc, 6, p3.TXID, r2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n2.Wait(t.Context(), ticket); !errors.Is(err, cellstore.ErrInvalidCaptureTicket) {
		t.Fatalf("old activation ticket accepted: %v", err)
	}
	if err := n2.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.PutTx(t.Context(), "after-restart", []byte("four"), nil); err != nil {
		t.Fatal(err)
	}
	last, _ := reopened.CaptureTicket(t.Context())
	if err := n2.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	p4, err := n2.Wait(t.Context(), last)
	if err != nil || p4.TXID != 6 || p4.Epoch != 6 {
		t.Fatalf("restart=%+v err=%v", p4, err)
	}
	var count int
	if err := reopened.DB.QueryRow(`SELECT count(*) FROM _cf_kv`).Scan(&count); err != nil || count != 4 {
		t.Fatalf("restart rows=%d err=%v", count, err)
	}
}

func TestNativeCaptureAcceptsRollbackSpillRejectsCorruptCommit(t *testing.T) {
	s, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.NativeSchema = true
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "spill"}
	c, err := s.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	r := &nativeRecorder{}
	n, err := NewNative(t.Context(), c, sc, 1, 0, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.Exec(`CREATE TABLE spills(v); PRAGMA cache_size=2; PRAGMA cache_spill=ON`); err != nil {
		t.Fatal(err)
	}
	tx, err := c.DB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 256; i++ {
		if _, err := tx.Exec(`INSERT INTO spills VALUES(zeroblob(4096))`); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "after-rollback", []byte("kept"), nil); err != nil {
		t.Fatal(err)
	}
	ticket, _ := c.CaptureTicket(t.Context())
	if err := n.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Wait(t.Context(), ticket); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(c.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() <= n.cut.EndOffset() {
		t.Fatal("fixture lacks rollback suffix")
	}
	if _, err := c.PutTx(t.Context(), "must-not-ack", []byte("bad-tail"), nil); err != nil {
		t.Fatal(err)
	}
	bad, _ := c.CaptureTicket(t.Context())
	err = c.WithNativeWriter(t.Context(), func(w *cellstore.NativeWriter) error {
		proof, err := w.Sample()
		if err != nil {
			return err
		}
		f, err := os.OpenFile(c.WALPath(), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		var b [1]byte
		if _, err := f.ReadAt(b[:], proof.EndOffset()-1); err != nil {
			return err
		}
		b[0] ^= 0xff
		_, err = f.WriteAt(b[:], proof.EndOffset()-1)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Poll(t.Context()); err == nil {
		t.Fatal("corrupt sampled suffix acknowledged")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := n.Wait(ctx, bad); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("corruption credited ticket: %v", err)
	}
}

func TestIdlePollSkipsProvedCutButVerifiesNewWork(t *testing.T) {
	ctx := t.Context()
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NativeSchema = true
	sc := cell.Scope{Namespace: "idle", Class: "__kv__", ID: "proof"}
	c, err := store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	n, err := NewNative(ctx, c, sc, 1, 0, &nativeRecorder{})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err := n.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.Exec("INSERT INTO _cf_kv(key,value,updated_ms) VALUES('raw',x'01',1)"); err != nil {
		t.Fatal(err)
	}
	if sampled, err := n.poll(ctx, true); err != nil || !sampled {
		t.Fatalf("unticketed commit missed: sampled=%v err=%v", sampled, err)
	}
	f, err := os.OpenFile(c.WALPath(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var last [1]byte
	offset := n.cut.EndOffset() - 1
	if _, err := f.ReadAt(last[:], offset); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{last[0] ^ 1}, offset); err != nil {
		t.Fatal(err)
	}
	defer f.WriteAt(last[:], offset)
	if sampled, err := n.poll(ctx, true); err != nil || sampled {
		t.Fatalf("idle poll re-read WAL: sampled=%v err=%v", sampled, err)
	}
	ticket, err := c.CaptureTicket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.poll(ctx, true); err == nil {
		t.Fatal("idle shortcut credited request despite corruption")
	}
	if _, ok := c.TicketProof(ticket); ok {
		t.Fatal("unvalidated ticket was credited")
	}
	if err := n.Checkpoint(ctx); err == nil {
		t.Fatal("rotated corrupted WAL")
	}
}
