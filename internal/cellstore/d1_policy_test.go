package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"cellhive/internal/cellstore/commitproof"

	sqlite3 "github.com/mattn/go-sqlite3"
)

func TestD1CannotInvokeCaptureProofHelper(t *testing.T) {
	if err := commitproof.Register(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(D1DriverName, OpenDSN(filepath.Join(t.TempDir(), "proof.db")))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := commitproof.Enable(t.Context(), conn); err != nil {
		t.Fatal(err)
	}
	stmt, err := conn.PrepareContext(t.Context(), `SELECT _cf_commitproof(3)`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var identity []byte
	if err := stmt.QueryRowContext(t.Context()).Scan(&identity); err != nil || len(identity) != 16 {
		t.Fatalf("host proof identity=%x err=%v", identity, err)
	}
	if err := stmt.QueryRowContext(TenantSQL(t.Context())).Scan(&identity); err == nil {
		t.Fatal("host-prepared capture helper exposed to tenant")
	}
	for _, query := range []string{`SELECT _cf_commitproof(0)`, `SELECT _CF_COMMITPROOF(1)`, `SELECT _cf_commitproof(2)`, `SELECT _cf_commitproof(3)`, `PRAGMA wal_autocheckpoint=1`} {
		var value any
		if err := conn.QueryRowContext(TenantSQL(t.Context()), query).Scan(&value); err == nil {
			t.Fatalf("tenant invoked capture control: %s", query)
		}
	}
	if err := stmt.QueryRowContext(t.Context()).Scan(&identity); err != nil {
		t.Fatal(err)
	}
}

func TestD1PreparedPolicySwitch(t *testing.T) {
	db, err := sql.Open(D1DriverName, OpenDSN(filepath.Join(t.TempDir(), "db")))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ExecContext(ctx, `CREATE TABLE _cf_secret(v); INSERT INTO _cf_secret VALUES ('secret')`); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		`CREATE TRIGGER evil AFTER INSERT ON _cf_secret BEGIN SELECT 1; END`,
		`CREATE TABLE _cf_new(v)`, `CREATE TABLE _CF_new(v)`,
		`CREATE TABLE IF NOT EXISTS _cf_secret(v)`,
		`PRAGMA writable_schema=ON; UPDATE sqlite_schema SET name='escaped' WHERE name='_cf_secret'`,
	} {
		if _, err := c.ExecContext(TenantSQL(ctx), query); err == nil {
			t.Fatalf("allowed: %s", query)
		}
	}
	stmt, err := c.PrepareContext(ctx, `SELECT v FROM _cf_secret`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var v string
	if err := stmt.QueryRowContext(ctx).Scan(&v); err != nil || v != "secret" {
		t.Fatalf("host: %q %v", v, err)
	}
	if err := stmt.QueryRowContext(TenantSQL(ctx)).Scan(&v); err == nil {
		t.Fatal("host-prepared statement bypassed tenant policy")
	}
	if err := stmt.QueryRowContext(ctx).Scan(&v); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(TenantSQL(ctx), `CREATE TABLE ordinary(v)`); err != nil {
		t.Fatal(err)
	}
	// Cache FTS5's external-content SELECT under host authorization first.
	if _, err := c.ExecContext(ctx, `CREATE VIRTUAL TABLE search USING fts5(v, content='_cf_secret'); INSERT INTO search(search) VALUES('rebuild')`); err != nil {
		t.Fatal(err)
	}
	query := `SELECT v FROM search WHERE search MATCH 'secret'`
	if err := c.QueryRowContext(ctx, query).Scan(&v); err != nil {
		t.Fatal(err)
	}
	if err := c.QueryRowContext(TenantSQL(ctx), query).Scan(&v); err == nil {
		t.Fatal("cached FTS5 content SELECT bypassed tenant policy")
	}
	if err := c.QueryRowContext(ctx, query).Scan(&v); err != nil {
		t.Fatal(err)
	}
}

func TestD1AuthorizerTempDDL(t *testing.T) {
	for _, query := range []string{
		`CREATE TEMP TABLE new_table(x)`,
		`CREATE INDEX temp.new_index ON t(x)`,
		`CREATE TEMP TRIGGER new_trigger AFTER INSERT ON t BEGIN SELECT 1; END`,
		`CREATE TEMP VIEW new_view AS SELECT * FROM t`,
		`DROP TABLE temp.t`, `DROP INDEX temp.idx`,
		`DROP TRIGGER temp.trg`, `DROP VIEW temp.v`,
	} {
		t.Run(query, func(t *testing.T) {
			raw, err := (&sqlite3.SQLiteDriver{}).Open(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			c := raw.(*sqlite3.SQLiteConn)
			// Seed objects before installing the existing always-on D1 policy.
			if _, err := c.Exec(`CREATE TEMP TABLE t(x); CREATE INDEX temp.idx ON t(x);
			CREATE TEMP TRIGGER trg AFTER INSERT ON t BEGIN SELECT 1; END;
			CREATE TEMP VIEW v AS SELECT * FROM t`, nil); err != nil {
				t.Fatal(err)
			}
			c.RegisterAuthorizer(d1Authorizer)
			_, err = c.Exec(query, nil)
			var sqliteErr sqlite3.Error
			if !errors.As(err, &sqliteErr) || sqliteErr.Code != sqlite3.ErrAuth {
				t.Fatalf("wanted authorization denial, got %v", err)
			}
		})
	}
}
