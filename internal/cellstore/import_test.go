package cellstore

import (
	"bytes"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenImportAtRejectsHostSchemasWithoutMutation(t *testing.T) {
	for _, tc := range []struct {
		name, schema string
		legacy       bool
	}{
		{"reserved", `CREATE TABLE _CF_custom(v)`, false},
		{"native", `CREATE TABLE _cf_KV(k BLOB PRIMARY KEY,v BLOB)`, false},
		{"damaged-current", `CREATE TABLE _cf_cell_meta(k,v)`, false},
		{"ambiguous", `CREATE TABLE cell_meta(k,v)`, false},
		{"legacy", `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
		CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
		INSERT INTO cell_meta VALUES('txid','41');`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "upload.sqlite")
			u := url.URL{Scheme: "file", Path: path}
			db, err := sql.Open(DriverName, u.String())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(tc.schema); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			c, err := OpenImportAt(t.Context(), path)
			if err == nil {
				c.Close()
				t.Fatal("host schema import accepted")
			}
			if tc.legacy && !errors.Is(err, ErrMigrationRequired) {
				t.Fatalf("legacy error: %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("rejected upload changed: %v", err)
			}
		})
	}
}

func TestOpenImportAtDoesNotRelaxNormalOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plain.sqlite")
	u := url.URL{Scheme: "file", Path: path}
	db, err := sql.Open(DriverName, u.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE sample(v); INSERT INTO sample VALUES(42)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if c, err := OpenAt(t.Context(), path); err == nil {
		c.Close()
		t.Fatal("normal startup accepted a plain image")
	}
	c, err := OpenImportAt(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	var value int
	if err := c.DB.QueryRow("SELECT v FROM sample").Scan(&value); err != nil || value != 42 {
		t.Fatalf("plain data=%d err=%v", value, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = OpenAt(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	missing := filepath.Join(t.TempDir(), "missing.sqlite")
	if c, err := OpenImportAt(t.Context(), missing); err == nil {
		c.Close()
		t.Fatal("missing upload created")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("missing upload created: %v", err)
	}
}
