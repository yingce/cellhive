package commitproof

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	sqlite3 "github.com/mattn/go-sqlite3"
)

func fixture(t *testing.T) (*Observer, *sql.Conn, string) {
	t.Helper()
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "proof.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	exec(t, c, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; PRAGMA synchronous=FULL; PRAGMA cache_size=5")
	o, err := Enable(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "CREATE TABLE data(k INTEGER PRIMARY KEY, v BLOB)")
	if _, err := o.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Pin the generation before any spill or checkpoint can recycle it.
	pin, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pin.ExecContext(context.Background(), "ROLLBACK"); pin.Close() })
	exec(t, pin, "BEGIN; SELECT count(*) FROM data")
	return o, c, path + "-wal"
}

func exec(t *testing.T, c *sql.Conn, q string) {
	t.Helper()
	if _, err := c.ExecContext(context.Background(), q); err != nil {
		t.Fatal(err)
	}
}

func TestRollbackSpillDoesNotExtendCommittedCut(t *testing.T) {
	o, c, path := fixture(t)
	before, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "BEGIN IMMEDIATE; WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<784) INSERT INTO data SELECT x,randomblob(4096) FROM n; ROLLBACK")
	var rows int
	if err := c.QueryRowContext(context.Background(), "SELECT count(*) FROM data").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("rollback rows=%d err=%v", rows, err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() <= before.EndOffset() {
		t.Fatalf("no real spill: EOF=%d cut=%d", st.Size(), before.EndOffset())
	}
	after, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if after.Sequence != before.Sequence || after.Position != before.Position {
		t.Fatalf("rollback advanced cut: %+v -> %+v", before, after)
	}
	exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(1, 'committed'); COMMIT")
	committed, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if committed.Sequence != before.Sequence+1 || committed.EndOffset() >= st.Size() {
		t.Fatalf("cut must track commit not spill EOF: %+v EOF=%d", committed, st.Size())
	}
	t.Logf("real rollback spill EOF=%d; SQLite committed cut before=%d after=%d", st.Size(), before.EndOffset(), committed.EndOffset())
}

func TestCommitHookDoesNotProveCommit(t *testing.T) {
	o, c, _ := fixture(t)
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := c.Raw(func(raw any) error {
		raw.(*sqlite3.SQLiteConn).RegisterCommitHook(func() int { calls++; return 1 })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(context.Background(), "INSERT INTO data VALUES(1,'aborted')"); err == nil {
		t.Fatal("commit hook did not abort")
	}
	b, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || a.Sequence != b.Sequence || a.Position != b.Position {
		t.Fatal("precommit callback credited as committed")
	}
}

func TestExistingWALIsNotAnObservedBaseline(t *testing.T) {
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "existing.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	exec(t, c, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE data(k)")
	o, err := Enable(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Sample(context.Background()); err == nil {
		t.Fatal("adopted unobserved existing WAL")
	}
	exec(t, c, "BEGIN; SELECT count(*) FROM data; COMMIT")
	if _, err := o.Sample(context.Background()); err == nil {
		t.Fatal("no-op invented baseline evidence")
	}
}

func TestSampledCommitRejectsDamage(t *testing.T) {
	for _, damage := range []string{"checksum", "lost-suffix", "inode", "salt"} {
		t.Run(damage, func(t *testing.T) {
			o, c, path := fixture(t)
			a, err := o.Sample(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(1,randomblob(8192)); COMMIT")
			b, err := o.Sample(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			switch damage {
			case "checksum":
				buf := []byte{0}
				if _, err = f.ReadAt(buf, b.EndOffset()-1); err != nil {
					t.Fatal(err)
				}
				buf[0] ^= 0xff
				if _, err = f.WriteAt(buf, b.EndOffset()-1); err != nil {
					t.Fatal(err)
				}
			case "lost-suffix":
				if err = f.Truncate(a.EndOffset()); err != nil {
					t.Fatal(err)
				}
			case "inode":
				data, e := os.ReadFile(path)
				if e != nil {
					t.Fatal(e)
				}
				if err = os.Rename(path, path+".old"); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			case "salt":
				if _, err = f.WriteAt([]byte{0, 0, 0, 0, 0, 0, 0, 0}, 16); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = o.Sample(context.Background()); err == nil {
				t.Fatal("damaged committed prefix accepted")
			}
		})
	}
}

func TestNewEventCannotRebindWALInode(t *testing.T) {
	o, c, path := fixture(t)
	exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(1,'B'); COMMIT")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = o.Sample(context.Background()); err == nil {
		t.Fatal("new commit event accepted a different inode")
	}
}

func TestCommittedSuffixMissingBeforeSample(t *testing.T) {
	o, c, path := fixture(t)
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(1,randomblob(8192)); COMMIT")
	if err := os.Truncate(path, a.EndOffset()); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Sample(context.Background()); err == nil {
		t.Fatal("valid A substituted for missing committed B")
	}
}

func TestLostObservationFailsClosed(t *testing.T) {
	for _, action := range []string{"active", "hook-replaced", "skipped"} {
		t.Run(action, func(t *testing.T) {
			o, c, _ := fixture(t)
			switch action {
			case "active":
				exec(t, c, "BEGIN IMMEDIATE")
				defer c.ExecContext(context.Background(), "ROLLBACK")
			case "hook-replaced":
				exec(t, c, "PRAGMA wal_autocheckpoint=0; INSERT INTO data VALUES(1,'B')")
			case "skipped":
				exec(t, c, "INSERT INTO data VALUES(1,'B'); INSERT INTO data VALUES(2,'C')")
			}
			if _, err := o.Sample(context.Background()); err == nil {
				t.Fatal("lost provenance accepted")
			}
		})
	}
}

func TestNoOpLateTicketUsesOriginalCut(t *testing.T) {
	o, c, _ := fixture(t)
	exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(1,'A'); COMMIT")
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "BEGIN IMMEDIATE; UPDATE data SET v='B' WHERE k=99; COMMIT")
	noop, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if noop.Sequence != a.Sequence || noop.Position != a.Position {
		t.Fatal("no-op manufactured a new cut")
	}
	exec(t, c, "BEGIN IMMEDIATE; INSERT INTO data VALUES(2,'B'); COMMIT")
	b, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if b.Sequence != a.Sequence+1 {
		t.Fatal("missing commit event")
	}
	if err := a.Validate(); err != nil {
		t.Fatalf("late original ticket lost: %v", err)
	}
}

func TestSampleLatestReborrowedConnection(t *testing.T) {
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "pooled.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE data(k)")
	readDB, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	pin, err := readDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	exec(t, pin, "BEGIN; SELECT count(*) FROM data")
	defer pin.ExecContext(context.Background(), "ROLLBACK")
	o, err := Enable(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "INSERT INTO data VALUES(1)")
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO data VALUES(2); INSERT INTO data VALUES(3)"); err != nil {
		t.Fatal(err)
	}
	reborrowed, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer reborrowed.Close()
	b, err := o.SampleLatest(context.Background(), reborrowed)
	if err != nil {
		t.Fatal(err)
	}
	if b.Sequence != a.Sequence+2 || b.Frames <= a.Frames {
		t.Fatal("latest bound did not include both commits")
	}
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
	// Same filename is not the same physical SQLite connection.
	other, err := readDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := Enable(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	if _, err := o.SampleLatest(context.Background(), other); err == nil {
		t.Fatal("observer rebound to a foreign connection")
	}
}

func TestSampleLatestRejectsMissingFinalCommit(t *testing.T) {
	o, c, path := fixture(t)
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "INSERT INTO data VALUES(1,'B'); INSERT INTO data VALUES(2,'C')")
	if err := os.Truncate(path, a.EndOffset()); err != nil {
		t.Fatal(err)
	}
	if _, err := o.SampleLatest(context.Background(), c); err == nil {
		t.Fatal("multi-event sampling hid missing committed suffix")
	}
}
