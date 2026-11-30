package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
)

func TestVerifiedImageRecoveryPreservesLocalOnReplayAndFenceFailure(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "recovery", Class: "__kv__", ID: "image"}
	m := &cellcapture.Manager{
		Store: s.Store, Committer: replicaCommitter{rep: s.Replica}, AutoSnapshot: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, 3, nil },
	}
	defer m.Stop()
	if _, err := m.Ensure(t.Context(), sc); err != nil {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	txid, err := c.PutTx(t.Context(), "proved", []byte("value"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Wait(t.Context(), sc, txid); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "local.db")
	want := []byte("unknown local evidence must survive a failed recovery")
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("accepted spool not yet recovered")
	r := cellcapture.ImageRecovery{Replica: s.Replica,
		Replay: func(context.Context, cell.Scope) error { return wantErr },
		Verify: func(context.Context, cell.Scope) error { return nil },
	}
	if _, err := r.Recover(t.Context(), sc, path); !errors.Is(err, wantErr) {
		t.Fatalf("replay failure=%v", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("replay failure changed local file: %v", err)
	}
	r.Replay = func(context.Context, cell.Scope) error { return nil }
	checks := 0
	r.Verify = func(context.Context, cell.Scope) error {
		checks++
		if checks > 1 {
			return wantErr
		}
		return nil
	}
	if _, err := r.Recover(t.Context(), sc, path); !errors.Is(err, wantErr) {
		t.Fatalf("publication fence failure=%v", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("fence failure changed local file: %v", err)
	}
	r.Verify = func(context.Context, cell.Scope) error { return nil }
	if err := os.WriteFile(path+"-journal", []byte("unknown rollback journal"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Recover(t.Context(), sc, path); err == nil {
		t.Fatal("accepted stale rollback journal beside replacement image")
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("rollback journal refusal changed local evidence: %v", err)
	}
	if err := os.Remove(path + "-journal"); err != nil {
		t.Fatal(err)
	}
	position, err := r.Recover(t.Context(), sc, path)
	if err != nil || position.Epoch != 3 || position.TXID != txid {
		t.Fatalf("verified position=%+v err=%v", position, err)
	}
	db, err := cellstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var got string
	if err := db.QueryRow(`SELECT value FROM _cf_kv WHERE key='proved'`).Scan(&got); err != nil || got != "value" {
		t.Fatalf("verified recovered row=%q err=%v", got, err)
	}
	restarted, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	restarted.RecoverVerified = r.Recover
	reopened, err := restarted.Cell(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.RecoveryPosition(); got != position {
		t.Fatalf("activation lost verified position: %+v want=%+v", got, position)
	}
}

func TestVerifiedImageRecoveryRejectsLocalWithoutChain(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "recovery", Class: "__kv__", ID: "missing"}
	path := filepath.Join(t.TempDir(), "local.db")
	r := cellcapture.ImageRecovery{Replica: s.Replica,
		Replay: func(context.Context, cell.Scope) error { return nil },
		Verify: func(context.Context, cell.Scope) error { return nil },
	}
	if p, err := r.Recover(t.Context(), sc, path); err != nil || p.TXID != 0 {
		t.Fatalf("fresh resource=%+v err=%v", p, err)
	}
	if err := os.WriteFile(path+"-wal", []byte("unknown WAL"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Recover(t.Context(), sc, path); err == nil {
		t.Fatal("discarded unknown local WAL without authority")
	}
}

func TestEmptyNativeKVReopensWithoutChain(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "recovery", Class: "__kv__", ID: "empty"}
	dir := t.TempDir()
	open := func() (*cellstore.Store, *cellstore.Cell, error) {
		st, err := cellstore.New(dir)
		if err != nil {
			t.Fatal(err)
		}
		st.NativeSchema = true
		st.RecoverVerified = (cellcapture.ImageRecovery{Replica: s.Replica, Replay: func(context.Context, cell.Scope) error { return nil }, Verify: func(context.Context, cell.Scope) error { return nil }}).Recover
		c, err := st.Cell(t.Context(), sc)
		return st, c, err
	}
	for range 2 {
		st, c, err := open()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.Get(t.Context(), "missing"); !errors.Is(err, cellstore.ErrNotFound) {
			t.Fatalf("empty read: %v", err)
		}
		st.Close()
	}
	st, c, err := open()
	if err != nil {
		t.Fatal(err)
	}
	path := c.Path
	if _, err := c.PutTx(t.Context(), "keep", []byte("unreplicated"), nil); err != nil {
		t.Fatal(err)
	}
	st.Close()
	st, _, err = open()
	defer st.Close()
	if !errors.Is(err, cellstore.ErrLocalWithoutChain) {
		t.Fatalf("nonempty orphan was admitted: %v", err)
	}
	db, err := cellstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var value string
	if err := db.QueryRow("SELECT value FROM _cf_kv WHERE key='keep'").Scan(&value); err != nil || value != "unreplicated" {
		t.Fatalf("lost evidence: %q %v", value, err)
	}
}

func TestNativeColdWriteAndAbortedDiskEviction(t *testing.T) {
	s, _ := newTestServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sc := cell.Scope{Namespace: "recovery", Class: "__kv__", ID: "large"}
	o, err := s.Owner.Claim(ctx, sc, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	s.Store.NativeSchema = true
	s.Store.RecoverVerified = (cellcapture.ImageRecovery{Replica: s.Replica, Replay: s.Uploader.FlushScope, Verify: func(context.Context, cell.Scope) error { return nil }}).Recover
	m := &cellcapture.Manager{Store: s.Store, NativeCuts: true, AutoSnapshot: true, SnapshotMaxBytes: 1 << 20, Committer: s.CaptureCommitter(), Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, o.Epoch, nil }}
	defer m.Stop()
	s.Store.Drop = m.Drop
	write := func(key string, value []byte) cell.LTXPosition {
		t.Helper()
		if _, err := m.Ensure(ctx, sc); err != nil {
			t.Fatal(err)
		}
		c, err := s.Store.Cell(ctx, sc)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.Put(ctx, key, value, nil); err != nil {
			t.Fatal(err)
		}
		ticket, err := c.CaptureTicket(ctx)
		if err != nil {
			t.Fatal(err)
		}
		pos, err := m.WaitTicket(ctx, sc, ticket)
		if err != nil {
			t.Fatal(err)
		}
		return pos
	}
	big := bytes.Repeat([]byte("x"), 2<<20)
	first := write("large", big)
	failure := errors.New("coverage check interrupted")
	checks := 0
	err = s.Store.ForgetWithVerify(ctx, sc, func() error {
		checks++
		if checks == 2 {
			return failure
		}
		return nil
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	if pos, err := c.DiskEvictionPosition(ctx, o.Epoch); err != nil || pos != first {
		t.Fatalf("restored eviction proof=%+v want=%+v err=%v", pos, first, err)
	}
	// Same-epoch restart should reuse the recovered cut without another baseline.
	if cut, err := m.Ensure(ctx, sc); err != nil || cut != first.TXID {
		t.Fatalf("resume cut=%d want=%d err=%v", cut, first.TXID, err)
	}
	second := write("after", []byte("restart"))
	if second.TXID != first.TXID+1 {
		t.Fatalf("delta position=%+v after %+v", second, first)
	}
	if _, err := c.DiskEvictionPosition(ctx, o.Epoch); err == nil {
		t.Fatal("mutable capture accepted as pristine")
	}
	if err := s.Store.Forget(ctx, sc); err != nil {
		t.Fatal(err)
	}
	c, err = s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	verify := func() error {
		pos, err := c.DiskEvictionPosition(ctx, o.Epoch)
		if err != nil {
			return err
		}
		ok, err := s.Replica.Covers(ctx, sc, pos.Epoch, pos.TXID)
		if err == nil && (!ok || pos != second) {
			return errors.New("incomplete bucket coverage")
		}
		return err
	}
	if err := s.Store.ForgetWithVerify(ctx, sc, verify); err != nil {
		t.Fatal(err)
	}
	c, err = s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := c.DB.QueryRowContext(ctx, "SELECT count(*) FROM _cf_kv WHERE (key='large' AND value=?) OR (key='after' AND value=?)", big, []byte("restart")).Scan(&n); err != nil || n != 2 {
		t.Fatalf("recovered rows=%d err=%v", n, err)
	}
	// A raw pre-capture SQL write must invalidate the recovery proof as well.
	if _, err := c.DB.ExecContext(ctx, "CREATE TABLE before_capture(n)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DiskEvictionPosition(ctx, o.Epoch); err == nil {
		t.Fatal("unproved raw write accepted for deletion")
	}
	if cut, err := m.Ensure(ctx, sc); err != nil || cut != second.TXID+1 {
		t.Fatalf("oversize streaming rebaseline cut=%d err=%v", cut, err)
	}
	if err := s.Store.Forget(ctx, sc); err != nil {
		t.Fatal(err)
	}
	c, err = s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.DB.QueryRowContext(ctx, "SELECT count(*) FROM before_capture").Scan(&n); err != nil {
		t.Fatal(err)
	}
}
