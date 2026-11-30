package main

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyImage(t *testing.T) {
	for _, tc := range []struct {
		name, prefix string
		unknown      bool
	}{
		{name: "legacy"},
		{name: "current", prefix: "_cf_"},
		{name: "unknown", unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "backup.db")
			db, err := sql.Open("sqlite3", path)
			if err != nil {
				t.Fatal(err)
			}
			schema := `CREATE TABLE unrelated(value TEXT)`
			if !tc.unknown {
				schema = `CREATE TABLE ` + tc.prefix + `cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
				INSERT INTO ` + tc.prefix + `cell_meta VALUES('txid','2');
				CREATE TABLE ` + tc.prefix + `kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
				INSERT INTO ` + tc.prefix + `kv(key,value,updated_ms) VALUES('a',X'01',0),('b',X'02',0);`
			}
			if _, err := db.Exec(schema); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			integrity, keys, err := verifyImage(context.Background(), path)
			if tc.unknown {
				if err == nil {
					t.Fatal("unknown schema accepted")
				}
			} else if err != nil || integrity != "ok" || keys != 2 {
				t.Fatalf("verify = %q, %d, %v", integrity, keys, err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("verification mutated backup")
			}
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 {
				t.Fatalf("verification created sidecars: %v", entries)
			}
		})
	}
}

func TestVerifyImageMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	if _, _, err := verifyImage(context.Background(), path); err == nil {
		t.Fatal("missing image accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("verification created missing image: %v", err)
	}
}
