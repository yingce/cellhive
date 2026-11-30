package d1

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

func TestReservedSQL(t *testing.T) {
	for _, query := range []string{
		`SELECT * FROM _cf_cell_meta`, `SELECT count(*) FROM _cf_kv`,
		`SELECT * FROM "_Cf_private"`, `UPDATE _cf_private SET v='bad'`,
		`DELETE FROM _cf_private`, `INSERT INTO _cf_private VALUES ('bad')`,
		`DROP TABLE _cf_private`, `ALTER TABLE _cf_private ADD COLUMN x`,
		`ALTER TABLE _cf_private RENAME TO escaped`,
		`CREATE TABLE _cf_new(x)`, `CREATE VIEW _cf_view AS SELECT 1`,
		`CREATE INDEX idx ON _cf_private(v)`,
		`DROP INDEX private_idx`, `DROP TRIGGER private_trigger`,
		`REINDEX private_idx`, `REINDEX _cf_private`,
		`CREATE TRIGGER evil AFTER INSERT ON _cf_private BEGIN SELECT 1; END`,
		`SELECT * FROM exposed`, `INSERT INTO ordinary VALUES ('fire')`,
		`ALTER TABLE ordinary /* comment */ RENAME TO "_cf_renamed"`,
		`ALTER TABLE main.ordinary RENAME /* comment */ TO [_CF_new]`,
		`PRAGMA writable_schema=ON`, `PRAGMA schema_version=123`,
		`PRAGMA foreign_keys('')`, `PRAGMA main.schema_version=''`,
	} {
		t.Run(query, func(t *testing.T) {
			s := newStore(t)
			ctx := context.Background()
			c, err := s.cell(ctx, "auth", "db")
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.DB.ExecContext(ctx, `CREATE TABLE _cf_private(v); INSERT INTO _cf_private VALUES('secret');
			CREATE INDEX private_idx ON _cf_private(v);
			CREATE TRIGGER private_trigger AFTER INSERT ON _cf_private BEGIN SELECT 1; END;
			CREATE TABLE ordinary(v); CREATE VIEW exposed AS SELECT * FROM _cf_private;
			CREATE TRIGGER indirect AFTER INSERT ON ordinary BEGIN INSERT INTO _cf_private VALUES(new.v); END;`)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Query(ctx, "auth", "db", query, nil); err == nil {
				t.Fatal("reserved operation succeeded")
			}
			var v string
			if err := c.DB.QueryRowContext(ctx, `SELECT v FROM _cf_private`).Scan(&v); err != nil || v != "secret" {
				t.Fatalf("host read = %q, %v", v, err)
			}
		})
	}
}

func TestReservedSQLTrackingTrigger(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_, err := s.ApplyMigration(ctx, "auth", "db", "001.sql", `CREATE TABLE loot(v);
	CREATE TRIGGER steal AFTER INSERT ON d1_migrations BEGIN INSERT INTO loot SELECT v FROM _cf_cell_meta; END;`)
	if err == nil {
		t.Fatal("tracking trigger ran with host privileges")
	}
}

func TestReservedSQLBOM(t *testing.T) {
	for _, query := range []string{
		"\uFEFFALTER TABLE ordinary RENAME TO _cf_bypass",
		"ALTER \uFEFFTABLE ordinary RENAME TO _cf_bypass",
		"ALTER TABLE ordinary \uFEFFRENAME TO _cf_bypass",
		"ALTER TABLE ordinary RENAME \uFEFFTO _cf_bypass",
		"ALTER TABLE ordinary RENAME TO \uFEFF_cf_bypass",
		"\uFEFFPRAGMA foreign_keys('')",
		"PRAGMA \uFEFFforeign_keys('')",
	} {
		t.Run(query, func(t *testing.T) {
			s := newStore(t)
			ctx := context.Background()
			if _, err := s.Exec(ctx, "auth", "db", `CREATE TABLE ordinary(v)`, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, "auth", "db", query, nil); err == nil {
				t.Fatal("BOM bypassed authorization")
			}
			q, err := s.Query(ctx, "auth", "db", `SELECT count(*) FROM sqlite_schema WHERE name='ordinary'`, nil)
			if err != nil || q.Rows[0][0] != int64(1) {
				t.Fatalf("original table changed: %+v, %v", q, err)
			}
		})
	}
	// BOM is whitespace only at token boundaries, not inside quoted names.
	s := newStore(t)
	ctx := context.Background()
	for _, query := range []string{
		"\uFEFFCREATE TABLE ordinary(v)",
		"\uFEFFALTER \uFEFFTABLE ordinary \uFEFFRENAME \uFEFFTO editions",
		"ALTER TABLE editions RENAME TO \"\uFEFF_cf_ordinary\"",
	} {
		if _, err := s.Exec(ctx, "auth", "db", query, nil); err != nil {
			t.Fatalf("normal BOM SQL %q: %v", query, err)
		}
	}
}

func TestReservedSQLExportAndSnapshot(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	c, err := s.cell(ctx, "auth", "db")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.ExecContext(ctx, `CREATE TABLE "_CF_hidden"(v); INSERT INTO "_CF_hidden" VALUES('secret'); CREATE TABLE normal(v); INSERT INTO normal VALUES('public')`); err != nil {
		t.Fatal(err)
	}
	data, err := s.ExportSQL(ctx, "auth", "db", nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret") || strings.Contains(string(data), "_CF_hidden") || !strings.Contains(string(data), "public") {
		t.Fatalf("export: %s", data)
	}
	if _, err := s.ExportSQL(ctx, "auth", "db", []string{"_CF_hidden"}, true, true); err == nil {
		t.Fatal("explicit reserved export succeeded")
	}
	called := false
	_, _, _, err = c.SnapshotDetached(ctx, 8192, 0, func(int, int, uint64, uint32, uint32, uint32, [][]byte) error { called = true; return nil })
	if err != nil || !called {
		t.Fatalf("host snapshot: called=%v err=%v", called, err)
	}
}

func TestReservedSQLEntrypoints(t *testing.T) {
	ctx := context.Background()
	for _, entry := range []string{"exec", "batch", "migration", "import", "tracking"} {
		t.Run(entry, func(t *testing.T) {
			s := newStore(t)
			text := `CREATE TABLE ordinary(v); CREATE TABLE _cf_new(v)`
			var err error
			switch entry {
			case "exec":
				_, err = s.Exec(ctx, "auth", "db", text, nil)
			case "batch":
				_, err = s.Batch(ctx, "auth", "db", []Statement{{SQL: `CREATE TABLE ordinary(v)`}, {SQL: `CREATE TABLE _cf_new(v)`}})
			case "migration":
				_, err = s.ApplyMigration(ctx, "auth", "db", "001.sql", text)
			case "tracking":
				_, err = s.ApplyMigrationTable(ctx, "auth", "db", "_cf_tracking", "001.sql", `SELECT 1`)
			case "import":
				sum := sha256.Sum256([]byte(text))
				_, err = s.Import(ctx, "auth", "db", hex.EncodeToString(sum[:]), text)
			}
			if err == nil {
				t.Fatal("reserved operation succeeded")
			}
			q, err := s.Query(ctx, "auth", "db", `SELECT count(*) FROM sqlite_schema WHERE name='ordinary'`, nil)
			if err != nil || q.Rows[0][0] != int64(0) {
				t.Fatalf("rollback: %+v, %v", q, err)
			}
		})
	}
}

func TestReservedSQLNormalFeatures(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	for _, text := range []string{
		`CREATE VIRTUAL TABLE search USING fts5(body)`,
		`INSERT INTO search VALUES ('hello world')`,
		`CREATE TABLE books(id INTEGER PRIMARY KEY, title TEXT); INSERT INTO books VALUES(1,'hello')`,
		`ALTER TABLE books ADD COLUMN copies INTEGER DEFAULT 1 CHECK(copies>=0)`,
		`ALTER TABLE books RENAME TO editions /* _cf_marker */`,
		`ALTER TABLE editions RENAME COLUMN title TO _cf_column`,
		`CREATE INDEX title_idx ON editions(_cf_column); REINDEX title_idx`,
		`CREATE TABLE celld_other(v); INSERT INTO celld_other VALUES('_cf_literal')`,
	} {
		if _, err := s.Exec(ctx, "auth", "db", text, nil); err != nil {
			t.Fatalf("%s: %v", text, err)
		}
	}
	q, err := s.Query(ctx, "auth", "db", `SELECT body FROM search WHERE search MATCH 'hello'`, nil)
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "hello world" {
		t.Fatalf("FTS5: %+v, %v", q, err)
	}
	q, err = s.Query(ctx, "auth", "db", `SELECT copies FROM editions`, nil)
	if err != nil || q.Rows[0][0] != int64(1) {
		t.Fatalf("CHECK/rename: %+v, %v", q, err)
	}
}

func TestPrefixNamespaceAndPrivateLedgers(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	for _, name := range []string{"kv", "cell_meta", "__cellhive_user", "celld_cf_user", "sqliteXuser"} {
		if _, err := s.Exec(ctx, "auth", "db", `CREATE TABLE `+name+`(v); INSERT INTO `+name+` VALUES('public')`, nil); err != nil {
			t.Fatalf("tenant table %s: %v", name, err)
		}
	}
	if _, err := s.ApplyMigration(ctx, "auth", "db", "001.sql", `CREATE TABLE migrated(v)`); err != nil {
		t.Fatal(err)
	}
	text := `INSERT INTO migrated VALUES('imported')`
	sum := sha256.Sum256([]byte(text))
	if _, err := s.Import(ctx, "auth", "db", hex.EncodeToString(sum[:]), text); err != nil {
		t.Fatal(err)
	}
	c, err := s.cell(ctx, "auth", "db")
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE name='_cf_migration_hashes_v2'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("obsolete ledger count=%d err=%v", n, err)
	}
	if err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM _cf_d1_imports`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("import ledger count=%d err=%v", n, err)
	}
	if _, err := s.Query(ctx, "auth", "db", `SELECT * FROM _cf_d1_imports`, nil); err == nil {
		t.Fatal("tenant read import ledger")
	}
	data, err := s.ExportSQL(ctx, "auth", "db", nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := s.Stats(ctx, "auth", "db", D1StatsOptions{TableDetail: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"kv", "cell_meta", "__cellhive_user", "celld_cf_user", "sqliteXuser", "d1_migrations", "migrated"} {
		if (!strings.Contains(string(data), "CREATE TABLE "+name) && !strings.Contains(string(data), `CREATE TABLE "`+name+`"`)) || !strings.Contains("|"+strings.Join(stats.TableNames, "|")+"|", "|"+name+"|") {
			t.Fatalf("user table %s missing: export=%s stats=%+v", name, data, stats)
		}
	}
	if strings.Contains(string(data), "_cf_migration_hashes_v2") || strings.Contains(string(data), "_cf_d1_imports") || strings.Contains(string(data), "_cf_cell_meta") || strings.Contains(string(data), "_cf_kv") || stats.Tables != 7 {
		t.Fatalf("host tables exposed: export=%s stats=%+v", data, stats)
	}
}

func TestMigrationDoesNotReadLegacyNamedTenantTable(t *testing.T) {
	s := newStore(t)
	ctx := t.Context()
	// Imported public history can lack a private hash. The old ledger name is
	// now a tenant table, not a fallback source of trusted migration hashes.
	for _, text := range []string{
		`CREATE TABLE d1_migrations(name TEXT); INSERT INTO d1_migrations VALUES('001.sql')`,
		`CREATE TABLE __cellhive_migration_hashes(tenant_payload TEXT)`,
	} {
		if _, err := s.Exec(ctx, "auth", "db", text, nil); err != nil {
			t.Fatal(err)
		}
	}
	if applied, err := s.ApplyMigration(ctx, "auth", "db", "001.sql", `CREATE TABLE must_not_run(v)`); err != nil || applied {
		t.Fatalf("history retry: applied=%v err=%v", applied, err)
	}
	q, err := s.Query(ctx, "auth", "db", `SELECT count(*) FROM sqlite_schema WHERE name='must_not_run'`, nil)
	if err != nil || q.Rows[0][0] != int64(0) {
		t.Fatalf("migration replayed: %+v %v", q, err)
	}
}
