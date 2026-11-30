package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/restore"
)

func TestNewCellUsesPrefixedMetadata(t *testing.T) {
	c, err := OpenAt(context.Background(), filepath.Join(t.TempDir(), "new.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var n int
	if err := c.DB.QueryRow(`SELECT count(*) FROM _cf_cell_meta WHERE k='txid'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("metadata: %d %v", n, err)
	}
}

const legacyFormatFixture = `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms>0;
CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
INSERT INTO cell_meta VALUES('txid','41');`

func TestLegacyOpenRequiresExplicitMaintenance(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(legacyFormatFixture); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if c, err := OpenAt(ctx, path); !errors.Is(err, ErrMigrationRequired) {
		if c != nil {
			c.Close()
		}
		t.Fatalf("normal legacy open: %v", err)
	}
	c, err := OpenMaintenanceAt(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "i"}, path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.DB.Exec(`INSERT INTO kv VALUES('a',x'01',NULL,0,0)`); err != nil {
		t.Fatal(err)
	}
	receipt, err := c.MigrateOffline(ctx, 41)
	if err != nil || receipt.TXID != 42 {
		t.Fatalf("migration: %+v %v", receipt, err)
	}
	if c.kvUpsert == nil || c.legacy {
		t.Fatal("runtime not rebound")
	}
	if _, err := c.MigrateOffline(ctx, 41); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Tx(ctx, func(tx *sql.Tx) error { _, err := tx.Exec(`INSERT INTO _cf_kv VALUES('b',x'02',NULL,0,0)`); return err }); err != nil {
		t.Fatal(err)
	}
	if id, err := c.TxID(ctx); err != nil || id != 43 {
		t.Fatalf("txid %d %v", id, err)
	}
}

func TestSchemaFormatRejectsInvalidExisting(t *testing.T) {
	for i, ddl := range []string{"", `CREATE TABLE unrelated(x)`, legacyFormatFixture + `CREATE TABLE _cf_collision(x)`, legacyFormatFixture + `CREATE TABLE _cf_cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL); INSERT INTO _cf_cell_meta VALUES('txid','41');`} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "existing.db")
			db, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(ddl); err != nil {
				t.Fatal(err)
			}
			db.Close()
			c, err := OpenAt(context.Background(), path)
			if err == nil {
				c.Close()
				t.Fatal("accepted malformed existing database")
			}
		})
	}
}

func TestSchemaFormatRejectsMalformedCommonShape(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE _cf_cell_meta(k TEXT,v TEXT); INSERT INTO _cf_cell_meta VALUES('txid','1'); CREATE TABLE _cf_kv(key TEXT,value BLOB,meta BLOB,updated_ms INTEGER,expires_ms INTEGER);`); err != nil {
		t.Fatal(err)
	}
	if _, err := DetectSchemaFormat(context.Background(), db); err == nil {
		t.Fatal("accepted missing PK/NOT NULL/default contracts")
	}
}

func TestSchemaFormatAmbiguityRequiresProtectedProvenance(t *testing.T) {
	for i, provenance := range []string{"", `INSERT INTO _cf_cell_meta VALUES('_cf_schema_format','2');`, `INSERT INTO _cf_cell_meta VALUES('_cf_schema_migration','{"format":1,"class":"__d1__","baseline":41,"txid":43}');`, `INSERT INTO _cf_cell_meta VALUES('_cf_schema_migration','{"format":1,"class":"__d1__","baseline":41,"txid":42}');`} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ambiguous.db")
			db, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := migrate(context.Background(), db); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`DELETE FROM _cf_cell_meta WHERE k='_cf_schema_format'`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(legacyFormatFixture); err != nil {
				t.Fatal(err)
			}
			if provenance != "" {
				if _, err := db.Exec(provenance); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := DetectSchemaFormat(context.Background(), db); err == nil {
				t.Fatal("accepted unknown/missing/future provenance")
			}
		})
	}
}

func TestRestoreMetadataBothFormats(t *testing.T) {
	for _, current := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "current"}[current], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "restore.db")
			db, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if current {
				err = migrate(context.Background(), db)
			} else {
				_, err = db.Exec(legacyFormatFixture)
			}
			if err != nil {
				t.Fatal(err)
			}
			db.Close()
			if err := AdoptRestoreFileTXID(context.Background(), path, 50); err != nil {
				t.Fatal(err)
			}
			c, err := OpenMaintenanceAt(context.Background(), cell.Scope{Class: "__kv__"}, path)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if id, err := c.TxID(context.Background()); err != nil || id != 50 {
				t.Fatalf("txid %d %v", id, err)
			}
		})
	}
}

func TestLegacySnapshotAndMigrationDeltaRestore(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(legacyFormatFixture + `INSERT INTO kv VALUES('old',x'0102',NULL,0,0)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	c, err := OpenMaintenanceAt(ctx, cell.Scope{Class: "__kv__"}, path)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tx, ps, commit, pages, err := c.SnapshotConsistent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ordered := make([]ltx.WALPage, 0, len(pages))
	for pg := uint32(1); pg <= commit; pg++ {
		ordered = append(ordered, ltx.WALPage{PageNo: pg, Data: pages[pg]})
	}
	base, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: ps, Commit: commit, MinTXID: 1, MaxTXID: tx}, ordered)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckpointTruncate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.AcquireReadLock(ctx); err != nil {
		t.Fatal(err)
	}
	receipt, err := c.MigrateOffline(ctx, 41)
	if err != nil {
		t.Fatal(err)
	}
	deltaPages, deltaCommit, err := continuationPages(c.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	delta, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: ps, Commit: deltaCommit, MinTXID: 42, MaxTXID: 42}, deltaPages)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "restored.db")
	if _, err := restore.ApplyFileWithFinalize(dest, [][]byte{base, delta}, func(p string, n uint64) error { return AdoptRestoreFileTXID(ctx, p, n) }); err != nil {
		t.Fatal(err)
	}
	restored, err := OpenMaintenanceAt(ctx, cell.Scope{Class: "__kv__"}, dest)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	got, err := restored.ValidateOffline(ctx, 41)
	if err != nil || got != receipt {
		t.Fatalf("restored receipt %+v %v", got, err)
	}
	if value, _, err := restored.Get(ctx, "old"); err != nil || string(value) != "\x01\x02" {
		t.Fatalf("restored bytes %x %v", value, err)
	}
	if next, err := restored.PutTx(ctx, "new", []byte("ok"), nil); err != nil || next != 43 {
		t.Fatalf("restored write %d %v", next, err)
	}
}
