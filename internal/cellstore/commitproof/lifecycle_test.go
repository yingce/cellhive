package commitproof

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sqlite3 "github.com/mattn/go-sqlite3"
)

func TestFunctionReplacementReleasesHookState(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "uninstalled"
		if enabled {
			name = "installed"
		}
		t.Run(name, func(t *testing.T) {
			if err := Register(); err != nil {
				t.Fatal(err)
			}
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "replace.db"))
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
			var o *Observer
			if enabled {
				o, err = Enable(context.Background(), c)
				if err != nil {
					t.Fatal(err)
				}
				exec(t, c, "INSERT INTO data VALUES(1)")
				if _, err := o.Sample(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			// Same name/arity/encoding invokes SQLite's destructor for the native
			// function. Subsequent WAL commits must not call freed hook state.
			if err := c.Raw(func(raw any) error {
				return raw.(*sqlite3.SQLiteConn).RegisterFunc("_cf_commitproof", func(int) string { return "replaced" }, false)
			}); err != nil {
				t.Fatal(err)
			}
			var replacement string
			if err := c.QueryRowContext(context.Background(), "SELECT _cf_commitproof(1)").Scan(&replacement); err != nil || replacement != "replaced" {
				t.Fatalf("replacement=%q err=%v", replacement, err)
			}
			for i := 0; i < 32; i++ {
				exec(t, c, "INSERT INTO data VALUES(2)")
			}
			if enabled {
				if _, err := o.Sample(context.Background()); err == nil {
					t.Fatal("replaced observation function accepted")
				}
			}
			// Force native sqlite3_close, not merely returning c to its pool.
			db.SetMaxIdleConns(0)
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if db.Stats().OpenConnections != 0 {
				t.Fatal("physical connection remains open")
			}
		})
	}
}

func TestPhysicalCloseReopenRejectsOldObserver(t *testing.T) {
	if err := Register(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "reopen.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0")
	old, err := Enable(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "CREATE TABLE data(k)")
	if _, err := old.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().OpenConnections != 0 {
		t.Fatal("test did not physically close SQLite")
	}
	reopened, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	fresh, err := Enable(context.Background(), reopened)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(old.identity, fresh.identity) {
		t.Fatal("reopened connection reused nonce")
	}
	if _, err := fresh.Sample(context.Background()); err == nil {
		t.Fatal("reopen fabricated baseline")
	}
	exec(t, reopened, "INSERT INTO data VALUES(1)")
	if _, err := old.SampleLatest(context.Background(), reopened); err == nil || !strings.Contains(err.Error(), "physical SQLite connection changed") {
		t.Fatalf("old observer not rejected by connection identity: %v", err)
	}
	if _, err := fresh.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointResetRejectsOldGeneration(t *testing.T) {
	o, c, _ := fixture(t)
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// fixture's separate reader pin remains active, so TRUNCATE must be busy.
	exec(t, c, "PRAGMA busy_timeout=0")
	var busy, log, checkpointed int
	if err := c.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &checkpointed); err != nil {
		t.Fatal(err)
	}
	if busy != 1 {
		t.Fatalf("reader pin failed to block TRUNCATE: %d %d %d", busy, log, checkpointed)
	}
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestUnpinnedResetIsNotSilentlyAdopted(t *testing.T) {
	for _, mode := range []string{"TRUNCATE", "RESTART"} {
		t.Run(mode, func(t *testing.T) {
			if err := Register(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "reset.db")
			db, err := sql.Open("sqlite3", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			exec(t, c, "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0")
			o, err := Enable(context.Background(), c)
			if err != nil {
				t.Fatal(err)
			}
			exec(t, c, "CREATE TABLE data(k, v)")
			a, err := o.Sample(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			pin, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			exec(t, pin, "BEGIN; SELECT count(*) FROM data")
			// Deliberately release the required generation pin. A runtime may only do
			// this after proving its captured cut; this observer has no reset protocol.
			exec(t, pin, "ROLLBACK")
			var busy, log, checkpointed int
			if err := c.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &log, &checkpointed); err != nil {
				t.Fatal(err)
			}
			if busy != 0 || log != checkpointed {
				t.Fatalf("%s did not complete: %d %d %d", mode, busy, log, checkpointed)
			}
			if mode == "TRUNCATE" {
				if log != 0 {
					t.Fatal("TRUNCATE left WAL frames")
				}
				if _, err := o.Sample(context.Background()); err == nil {
					t.Fatal("empty reset WAL accepted as previous cut")
				}
			} else {
				// RESTART permits the next writer to reset; it does not itself remove
				// the still-valid old WAL bytes or manufacture a new commit event.
				if log == 0 {
					t.Fatal("RESTART test had no WAL frames")
				}
				stillOld, err := o.Sample(context.Background())
				if err != nil || stillOld.Position != a.Position || stillOld.Sequence != a.Sequence {
					t.Fatalf("RESTART before next write changed cut: %+v %v", stillOld, err)
				}
			}
			exec(t, c, "INSERT INTO data VALUES(1,randomblob(32768))")
			h, err := os.ReadFile(path + "-wal")
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(h)) <= a.EndOffset() {
				t.Fatal("new generation did not exceed old frame bound")
			}
			if binary.BigEndian.Uint32(h[16:20]) == a.Salt1 && binary.BigEndian.Uint32(h[20:24]) == a.Salt2 {
				t.Fatal("SQLite did not rotate salts")
			}
			if err := a.Validate(); err == nil {
				t.Fatal("old proof survived reset")
			}
			if _, err := o.SampleLatest(context.Background(), c); err == nil {
				t.Fatal("new generation silently rebound to observer")
			}
		})
	}
}

func TestSecondWriterIsUnsupportedAndLeavesStaleCut(t *testing.T) {
	o, c, path := fixture(t)
	a, err := o.Sample(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	otherDB, err := sql.Open("sqlite3", strings.TrimSuffix(path, "-wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer otherDB.Close()
	if _, err := otherDB.Exec("INSERT INTO data VALUES(1,'external')"); err != nil {
		t.Fatal(err)
	}
	var value string
	if err := c.QueryRowContext(context.Background(), "SELECT v FROM data WHERE k=1").Scan(&value); err != nil || value != "external" {
		t.Fatalf("second write invisible: %q %v", value, err)
	}
	exec(t, c, "BEGIN; SELECT count(*) FROM data; COMMIT")
	stale, err := o.SampleLatest(context.Background(), c)
	if err != nil {
		t.Fatalf("negative demonstration changed behavior: %v", err)
	}
	if stale.Sequence != a.Sequence || stale.Position != a.Position {
		t.Fatal("expected connection-local hook to remain stale")
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() <= stale.EndOffset() {
		t.Fatal("second writer did not append beyond stale cut")
	}
	// This is NOT detection or safe read-barrier coverage. The unchanged nonce
	// authenticates c, not exclusive ownership of this database's writes.
	t.Logf("unsupported second writer visible to SELECT, but SampleLatest succeeds with stale end=%d vs WAL=%d", stale.EndOffset(), st.Size())
}
