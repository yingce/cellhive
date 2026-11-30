package cellstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConvertExportPreservesSourceAndImportsNewResource(t *testing.T) {
	_, conn := offlineFixture(t, "")
	dir := t.TempDir()
	source, target := filepath.Join(dir, "old.sqlite"), filepath.Join(dir, "converted.sqlite")
	if _, err := conn.ExecContext(t.Context(), `VACUUM INTO ?`, source); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := ConvertExport(t.Context(), source, target, "__kv__"); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(source)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("source changed: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(source + suffix); !os.IsNotExist(err) {
			t.Fatalf("source sidecar %s: %v", suffix, err)
		}
	}
	c, err := OpenImportAt(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var value, meta []byte
	var updated, expires int64
	if err := c.DB.QueryRow(`SELECT value,meta,updated_ms,expires_ms FROM _cf_kv WHERE key='hello'`).Scan(&value, &meta, &updated, &expires); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(value, []byte{0, 1, 255}) || string(meta) != "{}" || updated != 123 || expires != 456 {
		t.Fatalf("converted row %x %s %d %d", value, meta, updated, expires)
	}
	var receipts int
	if err := c.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("old migration receipt retained: %d %v", receipts, err)
	}
	if format, err := DetectSchemaFormat(t.Context(), c.DB); err != nil || format != SchemaNative {
		t.Fatalf("converted format=%v err=%v", format, err)
	}
	if _, err := c.TxID(t.Context()); !errors.Is(err, ErrNativeProgress) {
		t.Fatalf("converted export retained SQL watermark: %v", err)
	}
	if _, err := c.PutTx(t.Context(), "after-import", []byte("new"), nil); err != nil {
		t.Fatal(err)
	}
	if err := ConvertExport(t.Context(), source, target, "__kv__"); err == nil {
		t.Fatal("overwrote existing destination")
	}
}

func TestConvertExportRejectsNonStandaloneAndExistingPaths(t *testing.T) {
	_, conn := offlineFixture(t, "")
	dir := t.TempDir()
	source, target := filepath.Join(dir, "old.sqlite"), filepath.Join(dir, "converted.sqlite")
	if _, err := conn.ExecContext(t.Context(), `VACUUM INTO ?`, source); err != nil {
		t.Fatal(err)
	}
	if err := ConvertExport(t.Context(), source, source, "__kv__"); err == nil {
		t.Fatal("accepted in-place conversion")
	}
	if err := os.WriteFile(source+"-wal", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := ConvertExport(t.Context(), source, target, "__kv__"); err == nil {
		t.Fatal("accepted source with WAL sidecar")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("published rejected conversion: %v", err)
	}
	if err := os.Remove(source + "-wal"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ConvertExport(ctx, source, target, "__kv__"); err == nil {
		t.Fatal("ignored cancellation")
	}
	if err := ConvertExport(t.Context(), source, target, "unsupported"); err == nil {
		t.Fatal("accepted unknown class")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("published failed conversion: %v", err)
	}
}

func TestConvertExportDoesNotIncrementLegacyWatermark(t *testing.T) {
	_, conn := offlineFixture(t, "")
	if _, err := conn.ExecContext(t.Context(), `UPDATE cell_meta SET v='18446744073709551615' WHERE k='txid'`); err != nil {
		t.Fatal(err)
	}
	source, target := filepath.Join(t.TempDir(), "old.sqlite"), filepath.Join(t.TempDir(), "new.sqlite")
	if _, err := conn.ExecContext(t.Context(), `VACUUM INTO ?`, source); err != nil {
		t.Fatal(err)
	}
	if err := ConvertExport(t.Context(), source, target, "__kv__"); err != nil {
		t.Fatalf("new resource conversion depended on B+1: %v", err)
	}
}
