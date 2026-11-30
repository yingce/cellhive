package commitproof

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestNoCommitIsDistinctFromCorruptOrForeignProof(t *testing.T) {
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "empty.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec(t, conn, `PRAGMA journal_mode=WAL`)
	observer, err := Enable(t.Context(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := observer.Sample(t.Context()); !errors.Is(err, ErrNoCommit) {
		t.Fatalf("initial cut error=%v", err)
	}
	other, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := Enable(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	if _, err := observer.SampleLatest(t.Context(), other); err == nil || errors.Is(err, ErrNoCommit) {
		t.Fatalf("foreign physical connection reported baseline sentinel: %v", err)
	}
}
