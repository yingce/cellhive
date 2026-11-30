package cellstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"cellhive/internal/cell"
)

func TestNativeFormatHasNoPersistedTransactionWatermark(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.NativeSchema = true
	c, err := s.Cell(t.Context(), cell.Scope{Namespace: "n", Class: "__kv__", ID: "format2"})
	if err != nil {
		t.Fatal(err)
	}
	if format, err := DetectSchemaFormat(t.Context(), c.DB); err != nil || format != SchemaNative {
		t.Fatalf("format=%v err=%v", format, err)
	}
	var before, after int64
	if err := c.DB.QueryRow("SELECT total_changes()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(t.Context(), "bootstrap", []byte("unticketed before capture"), nil); err != nil {
		t.Fatal(err)
	}
	if err := c.DB.QueryRow("SELECT total_changes()").Scan(&after); err != nil || after-before != 1 {
		t.Fatalf("one Put changed %d rows, err=%v", after-before, err)
	}
	var count int
	if err := c.DB.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE name IN ('cell_meta','_cf_cell_meta')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("native persisted progress rows=%d err=%v", count, err)
	}
	if _, err := c.TxID(t.Context()); !errors.Is(err, ErrNativeProgress) {
		t.Fatalf("SQL watermark leaked: %v", err)
	}
	legacy, err := OpenAt(t.Context(), filepath.Join(t.TempDir(), "legacy.db"))
	if err != nil {
		t.Fatal(err)
	}
	path := legacy.Path
	legacy.Close()
	if _, err := openCellModeFormat(t.Context(), cell.Scope{Class: "__kv__"}, path, false, false, true); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("native admission accepted old format in place: %v", err)
	}
}

func TestNativeCutoverRejectsOldLocalBeforeRecovery(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sc := cell.Scope{Namespace: "test", Class: "__kv__", ID: "cutover"}
	old, err := store.Open(t.Context(), sc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.PutTx(t.Context(), "leading", []byte("keep"), nil); err != nil {
		t.Fatal(err)
	}
	path := old.Path
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	store.NativeSchema = true
	store.RecoverVerified = func(context.Context, cell.Scope, string) (cell.LTXPosition, error) {
		t.Fatal("recovery invoked before format validation")
		return cell.LTXPosition{}, nil
	}
	if _, err := store.Cell(t.Context(), sc); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("activation: %v", err)
	}
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var value string
	if err := db.QueryRow("SELECT value FROM _cf_kv WHERE key='leading'").Scan(&value); err != nil || value != "keep" {
		t.Fatalf("lost local value: %q, %v", value, err)
	}
}

func TestEmptyNativeKVRequiresPristineBootstrap(t *testing.T) {
	for name, sql := range map[string]string{
		"expired":        "INSERT INTO _cf_kv(key,value,updated_ms,expires_ms) VALUES('expired',x'01',1,2)",
		"extra-table":    "CREATE TABLE local_evidence(value TEXT)",
		"application-id": "PRAGMA application_id=9",
	} {
		t.Run(name, func(t *testing.T) {
			store, err := New(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			store.NativeSchema = true
			c, err := store.Cell(t.Context(), cell.Scope{Namespace: "n", Class: "__kv__", ID: "bootstrap"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.DB.ExecContext(t.Context(), sql); err != nil {
				t.Fatal(err)
			}
			if err := checkEmptyNativeKV(t.Context(), c.Path); !errors.Is(err, ErrLocalWithoutChain) {
				t.Fatalf("expected local evidence rejection, got %v", err)
			}
		})
	}
}
