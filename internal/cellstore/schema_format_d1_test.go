package cellstore_test

import (
	"context"
	"strings"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/d1"
)

func TestD1LegacyShapedUserTablesReopen(t *testing.T) {
	for _, name := range []string{"empty", "txid_like", "migrated_empty", "migrated_txid_like"} {
		populated := strings.HasSuffix(name, "txid_like")
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			cs, err := cellstore.New(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer cs.Close()
			sc := cell.Scope{Namespace: "test", Class: "__d1__", ID: "db"}
			if strings.HasPrefix(name, "migrated_") {
				path, err := cs.Path(sc)
				if err != nil {
					t.Fatal(err)
				}
				db, err := cellstore.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.Exec(`CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL); INSERT INTO cell_meta VALUES('txid','41'); CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0); CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms>0;`)
				db.Close()
				if err != nil {
					t.Fatal(err)
				}
				maintenance, err := cellstore.OpenMaintenanceAt(ctx, sc, path)
				if err != nil {
					t.Fatal(err)
				}
				_, err = maintenance.MigrateOffline(ctx, 41)
				maintenance.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			tenant := d1.New(cs)
			statements := []string{`CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)`, `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0)`}
			if populated {
				statements = append(statements, `INSERT INTO cell_meta VALUES('txid','999999')`, `INSERT INTO kv VALUES('user',x'01',NULL,0,0)`)
			}
			for _, statement := range statements {
				if _, err := tenant.Query(ctx, "test", "db", statement, nil); err != nil {
					t.Fatal(err)
				}
			}
			c, err := cs.Cell(ctx, sc)
			if err != nil {
				t.Fatal(err)
			}
			before, err := c.TxID(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := cs.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := cellstore.New(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			c, err = reopened.Cell(ctx, sc)
			if err != nil {
				t.Fatal(err)
			}
			if after, err := c.TxID(ctx); err != nil || after != before {
				t.Fatalf("host txid %d -> %d: %v", before, after, err)
			}
			var rows int
			if err := c.DB.QueryRow(`SELECT count(*) FROM cell_meta`).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if (rows == 1) != populated {
				t.Fatalf("user rows=%d", rows)
			}
			if _, err := d1.New(reopened).Query(ctx, "test", "db", `INSERT INTO cell_meta VALUES('after','reopen')`, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}
