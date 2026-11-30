package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/replica"
	"cellhive/internal/server"
)

func migrationFixture(t *testing.T, cut uint64) []byte {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "source.sqlite")
	db, err := sql.Open(cellstore.DriverName, path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
 CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
 CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms>0;
 INSERT INTO cell_meta VALUES ('txid',?),('created_ms','123');
 INSERT INTO kv VALUES('key',x'00ff',x'00',1,0)`, fmt.Sprint(cut))
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	spool := filepath.Join(dir, "snapshot.ltx")
	if _, err = server.EncodeOfflineSnapshot(t.Context(), path, spool, cut); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(spool)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Simulate a process dying after one immutable object has reached storage.
type interruptCreate struct {
	*bucket.FSBucket
	writes int
}

func (b *interruptCreate) ConditionalCreateReader(ctx context.Context, key string, r io.ReadSeeker, n int64) (string, error) {
	b.writes++
	if b.writes == 2 {
		return "", errors.New("injected second upload failure")
	}
	return b.FSBucket.ConditionalCreateReader(ctx, key, r, n)
}

func TestOfflineMigrationPreflightAndResume(t *testing.T) {
	ctx := t.Context()
	src, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dst, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw := migrationFixture(t, 41)
	scopes := []cell.Scope{control.Scope(), {Namespace: "tenant", Class: "__kv__", ID: "KV"}}
	for _, sc := range scopes {
		for _, b := range []bucket.Bucket{src, dst} {
			if _, _, err := replica.New(b).Append(ctx, sc, 7, raw); err != nil {
				t.Fatal(err)
			}
		}
	}
	plan := filepath.Join(t.TempDir(), "plan")
	if err := prepare(ctx, src, "source", "object", plan); err != nil {
		t.Fatal(err)
	}
	if err := apply(ctx, src, "source", "object", plan); err == nil {
		t.Fatal("accepted source as target")
	}
	if err := apply(ctx, dst, "target", "wrong", plan); err == nil {
		t.Fatal("accepted different coordination binding")
	}
	second := filepath.Join(plan, "1.ltx")
	original, err := os.ReadFile(second)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(second, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	hooked := &interruptCreate{FSBucket: dst}
	if err := apply(ctx, hooked, "target", "object", plan); err == nil || hooked.writes != 0 {
		t.Fatal("wrote before complete preflight", err)
	}
	if err = os.WriteFile(second, original, 0600); err != nil {
		t.Fatal(err)
	}
	if err := apply(ctx, hooked, "target", "object", plan); err == nil || hooked.writes != 2 {
		t.Fatal("missing injected failure", err)
	}
	if err := apply(ctx, hooked, "target", "object", plan); err != nil || hooked.writes != 3 {
		t.Fatal("resume did not publish only remaining scope", err)
	}
	if err := apply(ctx, hooked, "target", "object", plan); err != nil || hooked.writes != 3 {
		t.Fatal("retry not idempotent", err)
	}
	for _, sc := range scopes {
		e, err := image(ctx, replica.New(src), sc, filepath.Join(t.TempDir(), "old.db"))
		if err != nil || e.Cut != 41 {
			t.Fatal("source changed", e, err)
		}
		path := filepath.Join(t.TempDir(), "cold.db")
		e, err = image(ctx, replica.New(dst), sc, path)
		if err != nil || e.Cut != 42 {
			t.Fatal("incorrect restored cut", e, err)
		}
		db, err := sql.Open(cellstore.DriverName, path)
		if err != nil {
			t.Fatal(err)
		}
		var hex string
		err = db.QueryRow("SELECT hex(value) FROM _cf_kv WHERE key='key'").Scan(&hex)
		db.Close()
		if err != nil || hex != "00FF" {
			t.Fatal("lost BLOB", err, hex)
		}
	}
}

func TestPrepareNativeD1MigrationHashes(t *testing.T) {
	ctx := t.Context()
	sc := cell.Scope{Namespace: "tenant", Class: "__d1__", ID: "db"}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "native.sqlite")
	db, err := sql.Open(cellstore.DriverName, path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE _cf_kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
CREATE INDEX _cf_native_kv_expires ON _cf_kv(expires_ms) WHERE expires_ms>0;
CREATE TABLE _cf_migration_hashes_v2(table_name TEXT NOT NULL,name TEXT NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(table_name,name));
CREATE TABLE __cellhive_migration_hashes(tenant_payload TEXT);
INSERT INTO __cellhive_migration_hashes VALUES('tenant');
CREATE TABLE custom_history(id INTEGER PRIMARY KEY AUTOINCREMENT,name TEXT UNIQUE,applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL);
INSERT INTO custom_history(name) VALUES('0001.sql');`)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(dir, "old.ltx")
	if _, err := server.EncodeOfflineSnapshot(ctx, path, original, 41); err != nil {
		t.Fatal(err)
	}
	publish := func(path string) {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := replica.New(b).Append(ctx, sc, 7, raw); err != nil {
			t.Fatal(err)
		}
	}
	publish(original)
	converted := filepath.Join(dir, "new.ltx")
	e, err := prepareEntry(ctx, b, sc, t.TempDir(), converted)
	if err != nil || e.TargetHash == "" || e.Cut != 41 {
		t.Fatal(e, err)
	}
	publish(converted)
	restored := filepath.Join(dir, "cold.sqlite")
	if _, err := image(ctx, replica.New(b), sc, restored); err != nil {
		t.Fatal(err)
	}
	db, err = sql.Open(cellstore.DriverName, restored)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var filename, payload string
	if err := db.QueryRow(`SELECT name,tenant_payload FROM custom_history CROSS JOIN __cellhive_migration_hashes`).Scan(&filename, &payload); err != nil || filename != "0001.sql" || payload != "tenant" {
		t.Fatal(filename, payload, err)
	}
	e, err = prepareEntry(ctx, b, sc, t.TempDir(), converted)
	if err != nil || e.Cut != 42 || e.TargetHash != "" {
		t.Fatal(e, err)
	}
}

func TestOfflineRetiredEpochFloor(t *testing.T) {
	ctx := t.Context()
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := control.Scope()
	if _, _, err := replica.New(b).Append(ctx, sc, 7, migrationFixture(t, 41)); err != nil {
		t.Fatal(err)
	}
	key := sc.Key() + "/ltx/retired.json"
	if _, err = b.Put(ctx, key, []byte(`{"retired_below":4}`)); err != nil {
		t.Fatal(err)
	}
	plan := filepath.Join(t.TempDir(), "plan")
	if err = prepare(ctx, b, "source", "object", plan); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Put(ctx, key, []byte(`{"retired_below":5}`)); err != nil {
		t.Fatal(err)
	}
	if err = apply(ctx, b, "clone", "object", plan); err == nil {
		t.Fatal("changed clone GC floor accepted")
	}
}

func TestDefaultWorkerdCapturePreservesPrivateSchema(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "workerd", Class: "__do__", ID: "actor"}
	if _, _, err := replica.New(b).Append(t.Context(), sc, 7, migrationFixture(t, 41)); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	e, err := prepareEntry(t.Context(), b, sc, dir, filepath.Join(dir, "snap.ltx"))
	if err != nil || e.Cut != 41 || e.SourceHash == "" || e.TargetHash != "" {
		t.Fatalf("capture entry %+v: %v", e, err)
	}
}

func TestPrepareReportsAllRejectedScopesWithoutManifest(t *testing.T) {
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw := migrationFixture(t, 41)
	scopes := []cell.Scope{control.Scope(), {Namespace: "tenant", Class: "__unknown1__", ID: "one"}, {Namespace: "tenant", Class: "__unknown2__", ID: "two"}}
	for _, sc := range scopes {
		if _, _, err := replica.New(b).Append(t.Context(), sc, 7, raw); err != nil {
			t.Fatal(err)
		}
	}
	plan := filepath.Join(t.TempDir(), "plan")
	err = prepare(t.Context(), b, "src", "object", plan)
	for _, sc := range scopes[1:] {
		if err == nil || !strings.Contains(err.Error(), sc.String()) {
			t.Fatalf("missing failure for %s: %v", sc, err)
		}
	}
	if _, err := os.Stat(filepath.Join(plan, "manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("manifest after failed prepare: %v", err)
	}
}
