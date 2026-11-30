package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"cellhive/internal/wal"
)

func offlineFixture(t *testing.T, extra string) (*sql.DB, *sql.Conn) {
	t.Helper()
	db, err := sql.Open(D1DriverName, OpenDSN(filepath.Join(t.TempDir(), "migration.db")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	// Legacy schema from HEAD ebf8e23a, not the current runtime bootstrap.
	if _, err := db.Exec(`CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
		CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
		CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms>0;
		INSERT INTO cell_meta VALUES('txid','1'),('created_ms','123');`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE cell_meta SET v='41' WHERE k='txid';
		INSERT INTO cell_meta VALUES('custom_host_metadata','keep-me');
		INSERT INTO kv VALUES('hello', x'0001ff', x'7b7d', 123, 456);` + extra); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return db, conn
}

func TestOfflineMigrationReadonlyPreflight(t *testing.T) {
	_, conn := offlineFixture(t, "")
	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, `PRAGMA query_only=ON`); err != nil {
		t.Fatal(err)
	}
	r, err := ValidateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil || r != (OfflineMigrationReceipt{}) {
		t.Fatalf("legacy preflight %+v %v", r, err)
	}
	if _, err := ValidateOfflineSchema(ctx, conn, "__kv__", 40); err == nil {
		t.Fatal("accepted wrong baseline")
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA query_only=OFF`); err != nil {
		t.Fatal(err)
	}
	r, err = MigrateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil {
		t.Fatal(err)
	}
	var before, after int
	if err := conn.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA query_only=ON`); err != nil {
		t.Fatal(err)
	}
	r2, err := ValidateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil || r2 != r {
		t.Fatalf("current preflight %+v %v", r2, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&after); err != nil || after != before {
		t.Fatalf("preflight wrote %d -> %d %v", before, after, err)
	}
}

func TestOfflineMigrationExtensionGates(t *testing.T) {
	for _, mode := range []string{"unclaimed target", "validator writes", "bad output", "claims common"} {
		t.Run(mode, func(t *testing.T) {
			extra := `CREATE TABLE vectors(raw BLOB);`
			if mode == "unclaimed target" {
				extra += `CREATE VIEW _CF_VECTORS AS SELECT 1;`
			}
			_, conn := offlineFixture(t, extra)
			ctx := context.Background()
			ext := OfflineMigrationExtension{
				Validate: func(ctx context.Context, c *sql.Conn, migrated bool) ([]string, error) {
					if mode == "validator writes" {
						_, err := c.ExecContext(ctx, `UPDATE cell_meta SET v='999' WHERE k='txid'`)
						return nil, err
					}
					if mode == "claims common" {
						return []string{"vectors", "kv"}, nil
					}
					name := "vectors"
					if migrated {
						name = "_cf_vectors"
					}
					var count int
					err := c.QueryRowContext(ctx, `SELECT count(*) FROM `+name).Scan(&count)
					return []string{name}, err
				},
				Migrate: func(context.Context, *sql.Conn) error { return nil },
			}
			var err error
			if mode == "bad output" {
				_, err = MigrateOfflineSchema(ctx, conn, "__vectorize__", 41, ext)
			} else {
				_, err = ValidateOfflineSchema(ctx, conn, "__vectorize__", 41, ext)
			}
			if err == nil {
				t.Fatal("accepted unsafe extension")
			}
			var txid string
			if err := conn.QueryRowContext(ctx, `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != "41" {
				t.Fatalf("preflight/rollback changed txid %q %v", txid, err)
			}
			var queryOnly int
			if err := conn.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err != nil || queryOnly != 0 {
				t.Fatalf("query_only not restored %d %v", queryOnly, err)
			}
		})
	}
}

func TestOfflineMigrationPreflightIgnoresObsoleteDigests(t *testing.T) {
	for _, invalid := range []string{`UPDATE __cellhive_migration_hashes SET sha256='conflict' WHERE name='one';`, `INSERT INTO __cellhive_migration_hashes VALUES(NULL,'hash');`} {
		t.Run(invalid, func(t *testing.T) {
			_, conn := offlineFixture(t, offlineD1Ledgers+invalid)
			if _, err := ValidateOfflineSchema(context.Background(), conn, "__d1__", 41); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOfflineMigrationVerifyReadOnlyImage(t *testing.T) {
	db, conn := offlineFixture(t, "")
	ctx := context.Background()
	want, err := MigrateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil {
		t.Fatal(err)
	}
	var path string
	if err := conn.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE`); err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	ro, err := sql.Open(DriverName, "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	c, err := ro.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := ValidateOfflineSchema(ctx, c, "__kv__", 41)
	if err != nil || got != want {
		t.Fatalf("readonly restored image %+v %v", got, err)
	}
}

func TestOfflineMigrationTableTriggerSameName(t *testing.T) {
	_, conn := offlineFixture(t, `CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT); CREATE TABLE audit(body TEXT); CREATE TRIGGER docs AFTER INSERT ON docs BEGIN INSERT INTO audit VALUES(new.body); END;`)
	ctx := context.Background()
	if _, err := MigrateOfflineSchema(ctx, conn, "__d1__", 41); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO docs VALUES(1,'preserved')`); err != nil {
		t.Fatal(err)
	}
	var body string
	if err := conn.QueryRowContext(ctx, `SELECT body FROM audit`).Scan(&body); err != nil || body != "preserved" {
		t.Fatalf("trigger %q %v", body, err)
	}
}

func TestOfflineMigrationExtensionAtomic(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			_, conn := offlineFixture(t, `CREATE TABLE vectors(raw BLOB); INSERT INTO vectors VALUES(x'0123');`)
			ctx := context.Background()
			ext := OfflineMigrationExtension{
				Validate: func(ctx context.Context, c *sql.Conn, migrated bool) ([]string, error) {
					name := "vectors"
					if migrated {
						name = "_cf_vectors"
					}
					var n int
					err := c.QueryRowContext(ctx, `SELECT count(*) FROM `+name).Scan(&n)
					return []string{name}, err
				},
				Migrate: func(ctx context.Context, c *sql.Conn) error {
					if _, err := c.ExecContext(ctx, `ALTER TABLE vectors RENAME TO _cf_vectors`); err != nil {
						return err
					}
					if fail {
						return errors.New("injected rebuild failure")
					}
					return nil
				},
			}
			if r, err := ValidateOfflineSchema(ctx, conn, "__vectorize__", 41, ext); err != nil || r.TXID != 0 {
				t.Fatalf("preflight %+v %v", r, err)
			}
			r, err := MigrateOfflineSchema(ctx, conn, "__vectorize__", 41, ext)
			if fail {
				if err == nil {
					t.Fatal("expected failure")
				}
				var txid string
				if err := conn.QueryRowContext(ctx, `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != "41" {
					t.Fatalf("rollback %q %v", txid, err)
				}
			} else {
				if err != nil || r.TXID != 42 {
					t.Fatalf("migration %+v %v", r, err)
				}
				if r2, err := ValidateOfflineSchema(ctx, conn, "__vectorize__", 41, ext); err != nil || r2 != r {
					t.Fatalf("receipt %+v %v", r2, err)
				}
			}
		})
	}
}

func TestOfflineMigrationPreservesAndRetries(t *testing.T) {
	_, conn := offlineFixture(t, "")
	ctx := context.Background()
	r, err := MigrateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil {
		t.Fatal(err)
	}
	if r.Format != 1 || r.Class != "__kv__" || r.Baseline != 41 || r.TXID != 42 {
		t.Fatalf("receipt: %+v", r)
	}
	var value, meta string
	var updated, expires int
	if err := conn.QueryRowContext(ctx, `SELECT hex(value),hex(meta),updated_ms,expires_ms FROM _cf_kv WHERE key='hello'`).Scan(&value, &meta, &updated, &expires); err != nil {
		t.Fatal(err)
	}
	if value != "0001FF" || meta != "7B7D" || updated != 123 || expires != 456 {
		t.Fatalf("lost KV data: %s %s %d %d", value, meta, updated, expires)
	}
	var before, after int
	if err := conn.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	r2, err := MigrateOfflineSchema(ctx, conn, "__kv__", 41)
	if err != nil || r2 != r {
		t.Fatalf("retry: %+v %v", r2, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT total_changes()`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("retry wrote data: %d -> %d", before, after)
	}
	if _, err := MigrateOfflineSchema(ctx, conn, "__kv__", 42); err == nil {
		t.Fatal("accepted wrong baseline")
	}
	var txid string
	if err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != "42" {
		t.Fatalf("txid %s: %v", txid, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k='custom_host_metadata'`).Scan(&meta); err != nil || meta != "keep-me" {
		t.Fatalf("host metadata %s %v", meta, err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _cf_kv VALUES('no-expiry',x'01',NULL,0,0); SELECT * FROM _cf_kv INDEXED BY _cf_kv_expires WHERE expires_ms>0`); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineMigrationRejectsWithoutChanges(t *testing.T) {
	for _, tc := range []struct {
		name, class, extra string
		baseline           uint64
	}{
		{"table collision", "__kv__", `CREATE TABLE _CF_KV(x);`, 41},
		{"view collision", "__kv__", `CREATE VIEW _Cf_Cell_Meta AS SELECT 1;`, 41},
		{"index collision", "__kv__", `CREATE INDEX _CF_KV_EXPIRES ON kv(value);`, 41},
		{"trigger collision", "__kv__", `CREATE TRIGGER _CF_any AFTER INSERT ON kv BEGIN SELECT 1; END;`, 41},
		{"unknown dependency", "__kv__", `CREATE VIEW reads_host AS SELECT * FROM kv;`, 41},
		{"unknown index", "__kv__", `CREATE INDEX extra ON kv(value);`, 41},
		{"table shape", "__kv__", `ALTER TABLE kv ADD COLUMN unexpected TEXT;`, 41},
		{"quoted constraint is type", "__kv__", `DROP TABLE kv; CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB "NOT" "NULL",meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0); CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms>0;`, 41},
		{"attached database", "__kv__", `ATTACH DATABASE '' AS other;`, 41},
		{"legacy no TTL", "__kv__", `DROP INDEX kv_expires; ALTER TABLE kv DROP COLUMN expires_ms;`, 41},
		{"baseline", "__kv__", ``, 40},
		{"vectorize", "__vectorize__", ``, 41},
		{"unknown class", "Room", ``, 41},
		{"tenant context", "__kv__", ``, 41},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, conn := offlineFixture(t, tc.extra)
			ctx := context.Background()
			var before, after string
			if err := conn.QueryRowContext(ctx, `SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema ORDER BY name)`).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if tc.name == "tenant context" {
				ctx = TenantSQL(ctx)
			}
			if _, err := MigrateOfflineSchema(ctx, conn, tc.class, tc.baseline); err == nil {
				t.Fatal("accepted unsafe schema")
			}
			if err := conn.QueryRowContext(context.Background(), `SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema ORDER BY name)`).Scan(&after); err != nil {
				t.Fatal(err)
			}
			if before != after {
				t.Fatal("failed migration modified schema")
			}
			var txid string
			if err := conn.QueryRowContext(context.Background(), `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != "41" {
				t.Fatalf("txid %s %v", txid, err)
			}
		})
	}
}

func TestOfflineMigrationSingleWALCommitAndReopen(t *testing.T) {
	db, conn := offlineFixture(t, offlineD1Ledgers)
	ctx := context.Background()
	var path string
	if err := conn.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	before, err := wal.Read(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	r, err := MigrateOfflineSchema(ctx, conn, "__d1__", 41)
	if err != nil {
		t.Fatal(err)
	}
	after, err := wal.Read(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if after.CommitCount != before.CommitCount+1 {
		t.Fatalf("migration emitted %d WAL commits", after.CommitCount-before.CommitCount)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// No OpenAt: it still bootstraps old names and is deliberately not wired.
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	c, err := reopened.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r2, err := MigrateOfflineSchema(ctx, c, "__d1__", 41)
	if err != nil || r2 != r {
		t.Fatalf("reopened retry %+v %v", r2, err)
	}
	var integrity string
	if err := c.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("integrity %s %v", integrity, err)
	}
}

func TestOfflineMigrationControlAndD1LegacyOnly(t *testing.T) {
	for _, class := range []string{"__control__", "__d1__"} {
		t.Run(class, func(t *testing.T) {
			extra := `CREATE TABLE messages(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO messages VALUES(1,'preserved');`
			if class == "__d1__" {
				extra += `CREATE TABLE __cellhive_migration_hashes(name TEXT PRIMARY KEY,sha256 TEXT NOT NULL); INSERT INTO __cellhive_migration_hashes VALUES('one','hash');`
			}
			_, conn := offlineFixture(t, extra)
			ctx := context.Background()
			if _, err := MigrateOfflineSchema(ctx, conn, class, 41); err != nil {
				t.Fatal(err)
			}
			var value string
			if err := conn.QueryRowContext(ctx, `SELECT value FROM messages WHERE id=1`).Scan(&value); err != nil || value != "preserved" {
				t.Fatalf("business table %s %v", value, err)
			}
			if class == "__d1__" {
				assertNoMigrationHashes(t, conn)
			}
		})
	}
}

func TestOfflineMigrationRetryRejectsChangedState(t *testing.T) {
	for _, change := range []string{
		`CREATE TABLE kv(x);`,
		`CREATE VIEW _CF_conflict AS SELECT 1;`,
		`UPDATE _cf_cell_meta SET v='43' WHERE k='txid';`,
		`DELETE FROM _cf_cell_meta WHERE k='_cf_schema_migration';`,
	} {
		t.Run(change, func(t *testing.T) {
			_, conn := offlineFixture(t, "")
			ctx := context.Background()
			if _, err := MigrateOfflineSchema(ctx, conn, "__kv__", 41); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.ExecContext(ctx, change); err != nil {
				t.Fatal(err)
			}
			if _, err := MigrateOfflineSchema(ctx, conn, "__kv__", 41); err == nil {
				t.Fatal("accepted changed receipt state")
			}
		})
	}
}

const offlineD1Ledgers = `
CREATE TABLE __cellhive_migration_hashes(name TEXT PRIMARY KEY, sha256 TEXT NOT NULL);
INSERT INTO __cellhive_migration_hashes VALUES('one','a'),('two','b');
CREATE TABLE __cellhive_migration_hashes_v2(table_name TEXT NOT NULL, name TEXT NOT NULL, sha256 TEXT NOT NULL, PRIMARY KEY(table_name,name));
INSERT INTO __cellhive_migration_hashes_v2 VALUES('d1_migrations','one','old-digest'),('custom_history','one','different');
CREATE TABLE __cellhive_d1_imports(digest TEXT PRIMARY KEY, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL);
INSERT INTO __cellhive_d1_imports VALUES('digest','2020-01-02');
CREATE TABLE d1_migrations(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL);
INSERT INTO d1_migrations VALUES(7,'one','2020-01-01');
CREATE TABLE custom_history(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL);
INSERT INTO custom_history SELECT * FROM d1_migrations;
CREATE TABLE messages(body TEXT);
INSERT INTO messages VALUES('user data');
`

func assertNoMigrationHashes(t *testing.T, conn *sql.Conn) {
	t.Helper()
	var n int
	if err := conn.QueryRowContext(t.Context(), `SELECT count(*) FROM sqlite_schema WHERE name IN ('__cellhive_migration_hashes','__cellhive_migration_hashes_v2','_cf_migration_hashes_v2')`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("obsolete ledgers=%d err=%v", n, err)
	}
}

func TestOfflineMigrationD1PreservesHistory(t *testing.T) {
	_, conn := offlineFixture(t, offlineD1Ledgers)
	ctx := context.Background()
	if _, err := MigrateOfflineSchema(ctx, conn, "__d1__", 41); err != nil {
		t.Fatal(err)
	}
	assertNoMigrationHashes(t, conn)
	for _, table := range []string{"d1_migrations", "custom_history"} {
		var when string
		if err := conn.QueryRowContext(ctx, `SELECT CAST(applied_at AS TEXT) FROM `+table+` WHERE id=7 AND name='one'`).Scan(&when); err != nil || when != "2020-01-01" {
			t.Fatalf("%s history: %q %v", table, when, err)
		}
	}
	var when string
	if err := conn.QueryRowContext(ctx, `SELECT CAST(applied_at AS TEXT) FROM _cf_d1_imports WHERE digest='digest'`).Scan(&when); err != nil || when != "2020-01-02" {
		t.Fatalf("import time %s %v", when, err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO d1_migrations(name) VALUES('three')`); err != nil {
		t.Fatal(err)
	}
	var id int
	if err := conn.QueryRowContext(ctx, `SELECT id FROM d1_migrations WHERE name='three'`).Scan(&id); err != nil || id != 8 {
		t.Fatalf("sequence %d %v", id, err)
	}
	var body string
	if err := conn.QueryRowContext(ctx, `SELECT body FROM messages`).Scan(&body); err != nil || body != "user data" {
		t.Fatalf("user table %s %v", body, err)
	}
}

func TestOfflineMigrationD1DependencyRollsBack(t *testing.T) {
	_, conn := offlineFixture(t, offlineD1Ledgers+`CREATE VIEW tenant_view AS SELECT * FROM __cellhive_migration_hashes_v2;`)
	var before, after string
	if err := conn.QueryRowContext(context.Background(), `SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema ORDER BY name)`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := MigrateOfflineSchema(context.Background(), conn, "__d1__", 41); err == nil {
		t.Fatal("accepted dependent view")
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT group_concat(sql,';') FROM (SELECT sql FROM sqlite_schema ORDER BY name)`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("schema changed after dependency rejection")
	}
	var txid string
	if err := conn.QueryRowContext(context.Background(), `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != "41" {
		t.Fatalf("rollback txid %s %v", txid, err)
	}
	var count int
	if err := conn.QueryRowContext(context.Background(), `SELECT count(*) FROM __cellhive_migration_hashes`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("rollback ledger %d %v", count, err)
	}
}

func TestOfflineMigrationPreservesTenantDependencies(t *testing.T) {
	_, conn := offlineFixture(t, `
		CREATE TABLE docs(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT);
		CREATE INDEX docs_nonempty ON docs(length(body)) WHERE body<>'';
		CREATE VIEW published AS SELECT * FROM docs;
		CREATE VIRTUAL TABLE search USING fts5(body,content='docs',content_rowid='id');
		CREATE TRIGGER docs_search AFTER INSERT ON docs BEGIN INSERT INTO search(rowid,body) VALUES(new.id,new.body); END;
		INSERT INTO docs(body) VALUES('before migration');
	`)
	ctx := context.Background()
	if _, err := MigrateOfflineSchema(ctx, conn, "__d1__", 41); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(TenantSQL(ctx), `INSERT INTO docs(body) VALUES('after migration')`); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := conn.QueryRowContext(TenantSQL(ctx), `SELECT count(*) FROM search WHERE search MATCH 'migration'`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("FTS search count %d %v", count, err)
	}
	if err := conn.QueryRowContext(TenantSQL(ctx), `SELECT count(*) FROM published`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("view count %d %v", count, err)
	}
	if _, err := conn.ExecContext(TenantSQL(ctx), `ALTER TABLE docs ADD COLUMN checked INTEGER CHECK(checked>0)`); err != nil {
		t.Fatal(err)
	}
}

func TestNativeD1HashCleanupRejectsUnknownSchema(t *testing.T) {
	for _, schema := range []string{
		`CREATE TABLE _cf_migration_hashes_v2(tenant_payload TEXT)`,
		`CREATE TABLE _cf_migration_hashes_v2(table_name TEXT NOT NULL,name TEXT NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(table_name,name));
		CREATE TABLE dependent(t TEXT,n TEXT, FOREIGN KEY(t,n) REFERENCES _cf_migration_hashes_v2(table_name,name) ON DELETE CASCADE)`,
	} {
		_, conn := offlineFixture(t, schema)
		if changed, err := RemoveNativeD1MigrationHashes(t.Context(), conn); err == nil || changed {
			t.Fatalf("unexpected cleanup result changed=%t err=%v", changed, err)
		}
		var n int
		if err := conn.QueryRowContext(t.Context(), `SELECT count(*) FROM sqlite_schema WHERE name='_cf_migration_hashes_v2'`).Scan(&n); err != nil || n != 1 {
			t.Fatalf("table count after rejected cleanup=%d err=%v", n, err)
		}
	}
}
