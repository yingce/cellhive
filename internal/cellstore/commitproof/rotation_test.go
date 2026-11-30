package commitproof

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestResetStartsNewIdentityWithoutHealingLostHook(t *testing.T) {
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "rotation.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec(t, conn, `PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0`)
	old, err := Enable(t.Context(), conn)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, conn, `CREATE TABLE data(v)`)
	if _, err := old.Sample(t.Context()); err != nil {
		t.Fatal(err)
	}
	exec(t, conn, `PRAGMA wal_checkpoint(TRUNCATE)`)
	next, err := Reset(t.Context(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.SampleLatest(t.Context(), conn); err == nil || errors.Is(err, ErrNoCommit) {
		t.Fatalf("old observer survived reset: %v", err)
	}
	if _, err := next.Sample(t.Context()); !errors.Is(err, ErrNoCommit) {
		t.Fatalf("reset invented baseline: %v", err)
	}
	exec(t, conn, `INSERT INTO data VALUES('new generation')`)
	if p, err := next.Sample(t.Context()); err != nil || p.Sequence != 1 {
		t.Fatalf("new generation=%+v err=%v", p, err)
	}
	exec(t, conn, `PRAGMA wal_autocheckpoint=17`)
	if _, err := Reset(t.Context(), conn); err == nil {
		t.Fatal("reset healed lost hook provenance")
	}
}
