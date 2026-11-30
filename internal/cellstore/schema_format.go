package cellstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"cellhive/internal/cell"
)

var ErrMigrationRequired = errors.New("cellstore: offline schema migration required")

const nativeExpiryIndexSQL = `CREATE INDEX _cf_native_kv_expires ON _cf_kv(expires_ms) WHERE expires_ms > 0`

type SchemaFormat int

const (
	SchemaLegacy SchemaFormat = iota + 1
	SchemaCurrent
	SchemaNative // protected format 2, no SQL transaction watermark or receipt
)

// DetectSchemaFormat never writes or repairs metadata. An empty existing file
// is not a new cell. Legacy format is readable only for recovery/maintenance.
func DetectSchemaFormat(ctx context.Context, db *sql.DB) (SchemaFormat, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	objects, err := offlineSchemaObjects(ctx, conn)
	if err != nil {
		return 0, err
	}
	if index, ok := objects["_cf_native_kv_expires"]; ok {
		kv := objects["_cf_kv"]
		_, meta := objects["_cf_cell_meta"]
		if meta || kv.kind != "table" || index.kind != "index" || index.parent != "_cf_kv" ||
			offlineSchemaShape(kv.sql) != offlineSchemaShape(`CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0)`) ||
			offlineSchemaShape(index.sql) != offlineSchemaShape(nativeExpiryIndexSQL) {
			return 0, errors.New("cellstore: invalid native schema")
		}
		return SchemaNative, nil
	}
	format, prefix := SchemaLegacy, ""
	if _, ok := objects["_cf_cell_meta"]; ok {
		format, prefix = SchemaCurrent, "_cf_"
	}
	if format == SchemaLegacy {
		for name := range objects {
			if strings.HasPrefix(name, "_cf_") {
				return 0, fmt.Errorf("cellstore: mixed schema or target collision %q", name)
			}
		}
	}
	for _, name := range []string{"cell_meta", "kv"} {
		o, ok := objects[prefix+name]
		if !ok || o.kind != "table" || o.name != prefix+name {
			return 0, fmt.Errorf("cellstore: missing or malformed %s", prefix+name)
		}
		shape := `CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)`
		if name == "kv" {
			shape = `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0)`
		}
		if offlineSchemaShape(o.sql) != offlineSchemaShape(shape) {
			return 0, fmt.Errorf("cellstore: malformed common schema %s", prefix+name)
		}
	}
	var n uint64
	if format != SchemaNative {
		var text string
		if err := conn.QueryRowContext(ctx, `SELECT v FROM `+prefix+`cell_meta WHERE k='txid'`).Scan(&text); err != nil {
			return 0, err
		}
		var err error
		n, err = strconv.ParseUint(text, 10, 64)
		if err != nil || n == 0 {
			return 0, fmt.Errorf("cellstore: invalid persisted txid %q", text)
		}
	}
	if format == SchemaCurrent {
		var version string
		err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k='_cf_schema_format'`).Scan(&version)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
		if err == nil && version != "1" {
			return 0, fmt.Errorf("cellstore: unsupported schema format %q", version)
		}
		_, oldMeta := objects["cell_meta"]
		_, oldKV := objects["kv"]
		if oldMeta && oldKV && errors.Is(err, sql.ErrNoRows) {
			// User names, shapes and txid-like values cannot establish provenance.
			// Fresh cells carry a protected version; migrated cells carry a protected
			// receipt that remains valid after subsequent application commits.
			var encoded string
			if err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k=?`, offlineReceiptKey).Scan(&encoded); err != nil {
				return 0, fmt.Errorf("cellstore: ambiguous schema without current-format provenance: %w", err)
			}
			var receipt OfflineMigrationReceipt
			if err := json.Unmarshal([]byte(encoded), &receipt); err != nil || receipt.Format != 1 || receipt.Baseline == 0 || receipt.Baseline == ^uint64(0) || receipt.TXID != receipt.Baseline+1 || receipt.TXID > n || receipt.Class == "" {
				return 0, errors.New("cellstore: invalid current-format migration provenance")
			}
		}
	}
	// Prepare validates the common column contract without mutating the file.
	rows, err := conn.QueryContext(ctx, `SELECT key,value,meta,updated_ms,expires_ms FROM `+prefix+`kv LIMIT 0`)
	if err != nil {
		return 0, err
	}
	rows.Close()
	return format, nil
}

func metadataTable(ctx context.Context, db *sql.DB) (string, error) {
	format, err := DetectSchemaFormat(ctx, db)
	if err != nil {
		return "", err
	}
	if format == SchemaLegacy {
		return "cell_meta", nil
	}
	return "_cf_cell_meta", nil
}

func prepareCellSchema(ctx context.Context, db *sql.DB, fresh, maintenance, native bool) (SchemaFormat, error) {
	if fresh && !maintenance {
		var count int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema`).Scan(&count); err != nil {
			return 0, err
		}
		if count != 0 {
			return 0, errors.New("cellstore: new path already contains schema")
		}
		if err := migrateFormat(ctx, db, native); err != nil {
			return 0, err
		}
	}
	format, err := DetectSchemaFormat(ctx, db)
	if err == nil && format == SchemaLegacy && !maintenance {
		err = ErrMigrationRequired
	}
	return format, err
}

// OpenMaintenanceAt opens an existing authoritative image without bootstrap.
// The caller must fence ownership and quiesce all producers before using it.
func OpenMaintenanceAt(ctx context.Context, scope cell.Scope, path string) (*Cell, error) {
	return openCellMode(ctx, scope, path, false, true)
}

// MigrateOffline requires caller-established capture before entry. A nonzero
// receipt proves local COMMIT only, even if subsequent statement rebind fails.
// Exact-ticket durability and bucket restore proof are the caller's obligation.
func (c *Cell) MigrateOffline(ctx context.Context, baseline uint64, extensions ...OfflineMigrationExtension) (OfflineMigrationReceipt, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.maintenance || c.closed.Load() {
		return OfflineMigrationReceipt{}, errors.New("cellstore: migration requires an open maintenance handle")
	}
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return OfflineMigrationReceipt{}, err
	}
	receipt, err := MigrateOfflineSchema(ctx, conn, c.Scope.Class, baseline, extensions...)
	conn.Close()
	if err != nil {
		return receipt, err
	}
	if c.kvUpsert != nil {
		_ = c.kvUpsert.Close()
		c.kvUpsert = nil
	}
	c.legacy = false
	c.txid, c.txidOK = receipt.TXID, true
	c.Ephemeral.Clear()
	c.kvUpsert, err = c.DB.PrepareContext(ctx, kvUpsertSQL)
	return receipt, err
}

// ValidateOffline performs a read-only preflight under the Cell write gate.
func (c *Cell) ValidateOffline(ctx context.Context, baseline uint64, extensions ...OfflineMigrationExtension) (OfflineMigrationReceipt, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.maintenance || c.closed.Load() {
		return OfflineMigrationReceipt{}, errors.New("cellstore: validation requires an open maintenance handle")
	}
	conn, err := c.DB.Conn(ctx)
	if err != nil {
		return OfflineMigrationReceipt{}, err
	}
	defer conn.Close()
	return ValidateOfflineSchema(ctx, conn, c.Scope.Class, baseline, extensions...)
}
