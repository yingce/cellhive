package cellstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// OfflineMigrationReceipt proves only a local SQLite commit, NOT durability or
// ownership. The coordinator must prove capture and bucket recovery at TXID.
type OfflineMigrationReceipt struct {
	Format   int    `json:"format"`
	Class    string `json:"class"`
	Baseline uint64 `json:"baseline"`
	TXID     uint64 `json:"txid"`
}

const offlineReceiptKey = "_cf_schema_migration"

// OfflineMigrationExtension supplies class-owned conversion without importing
// the service package into cellstore. Validate must be read-only and return
// every validated existing object name, including indexes and virtual shadows.
// It must reject mixed formats and target collisions. Migrate joins the core
// transaction; it must never begin, commit or roll back a transaction itself.
// Currently exactly one extension is required for __vectorize__, and no other
// class accepts extensions. Neither callback may claim common host objects.
type OfflineMigrationExtension struct {
	Validate func(context.Context, *sql.Conn, bool) ([]string, error)
	Migrate  func(context.Context, *sql.Conn) error
}

// ValidateOfflineSchema checks a stable read snapshot without schema/data writes.
// A valid legacy image at baseline returns a ZERO receipt. A migrated image must
// contain the matching receipt and be exactly at baseline+1. Restored-image
// verification MUST require a nonzero receipt, not merely a nil error.
// The dedicated connection must have no active transaction. Unlike migration,
// validation supports read-only connections and non-WAL restored images.
func ValidateOfflineSchema(ctx context.Context, conn *sql.Conn, class string, baseline uint64, extensions ...OfflineMigrationExtension) (OfflineMigrationReceipt, error) {
	return offlineSchemaOperation(ctx, conn, class, baseline, true, false, extensions...)
}

// MigrateOfflineSchema is a staged maintenance primitive, not a runtime entry
// point. conn must be a dedicated, already-open authoritative WAL connection
// with no transaction. It owns exactly one BEGIN IMMEDIATE/COMMIT. A retry uses
// the ORIGINAL baseline and returns the existing receipt without another write.
//
// Before calling, the future coordinator must stop all producers, retain owner
// and resource fences, initialize capture, then obtain the baseline under the
// Cell write gate. After committing it must update the Cell txid mirror, retire
// old prepared statements, and retain capture's read lock until exact-txid
// durability and independently restored bucket-image checks succeed. This API
// does none of that wiring and MUST NOT be called on a live runtime Cell.
//
// Only the explicitly catalogued current KV, D1, queue, cron, workflow and
// control common schemas are supported. Vectorize requires its native extension;
// all other classes fail closed, not partially migrate.
func MigrateOfflineSchema(ctx context.Context, conn *sql.Conn, class string, baseline uint64, extensions ...OfflineMigrationExtension) (OfflineMigrationReceipt, error) {
	return offlineSchemaOperation(ctx, conn, class, baseline, false, false, extensions...)
}

func offlineSchemaOperation(ctx context.Context, conn *sql.Conn, class string, baseline uint64, readonly, nativeTarget bool, extensions ...OfflineMigrationExtension) (receipt OfflineMigrationReceipt, err error) {
	if tenant, _ := ctx.Value(tenantSQLKey{}).(bool); tenant {
		return receipt, errors.New("cellstore: offline migration requires host context")
	}
	if conn == nil || baseline == 0 || (!nativeTarget && baseline == math.MaxUint64) {
		return receipt, errors.New("cellstore: invalid offline migration connection/baseline")
	}
	switch class {
	case "__kv__", "__d1__", "__control__", "__queue__", "__cron__", "__timer__", "__workflow__":
		if len(extensions) != 0 {
			return receipt, errors.New("cellstore: extension not allowed for class")
		}
	case "__vectorize__":
		if len(extensions) != 1 || extensions[0].Validate == nil || extensions[0].Migrate == nil {
			return receipt, errors.New("cellstore: vectorize requires one complete migration extension")
		}
	default:
		return receipt, fmt.Errorf("cellstore: unsupported offline migration class %q", class)
	}
	for _, p := range []struct {
		name string
		want int
	}{{"legacy_alter_table", 0}, {"foreign_keys", 1}, {"writable_schema", 0}} {
		var value int
		if err := conn.QueryRowContext(ctx, "PRAGMA "+p.name).Scan(&value); err != nil {
			return receipt, err
		}
		if value != p.want {
			return receipt, fmt.Errorf("cellstore: migration requires %s=%d", p.name, p.want)
		}
	}
	var mode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return receipt, err
	}
	if !readonly && mode != "wal" {
		return receipt, errors.New("cellstore: offline migration requires WAL")
	}
	var tempCount int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM temp.sqlite_schema`).Scan(&tempCount); err != nil {
		return receipt, err
	}
	if tempCount != 0 {
		return receipt, errors.New("cellstore: migration rejects temporary schema dependencies")
	}
	var attached int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM pragma_database_list WHERE name NOT IN ('main','temp')`).Scan(&attached); err != nil {
		return receipt, err
	}
	if attached != 0 {
		return receipt, errors.New("cellstore: migration rejects attached databases")
	}
	if readonly {
		var queryOnly int
		if err := conn.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err != nil {
			return receipt, err
		}
		if queryOnly == 0 {
			if _, err := conn.ExecContext(ctx, `PRAGMA query_only=ON`); err != nil {
				return receipt, err
			}
			defer func() {
				if _, restoreErr := conn.ExecContext(context.Background(), `PRAGMA query_only=OFF`); restoreErr != nil {
					err = errors.Join(err, restoreErr)
					_ = conn.Raw(func(any) error { return driver.ErrBadConn })
				}
			}()
		}
	}
	begin := "BEGIN IMMEDIATE"
	if readonly {
		begin = "BEGIN"
	}
	if _, err := conn.ExecContext(ctx, begin); err != nil {
		return receipt, err
	}
	finished := false
	defer func() {
		if !finished {
			if _, rollbackErr := conn.ExecContext(context.Background(), "ROLLBACK"); rollbackErr != nil {
				err = errors.Join(err, fmt.Errorf("cellstore: migration rollback: %w", rollbackErr))
				// Never return an uncertain transaction to the connection pool.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}()
	objects, err := offlineSchemaObjects(ctx, conn)
	if err != nil {
		return receipt, err
	}
	_, newMeta := objects["_cf_cell_meta"]
	_, oldMeta := objects["cell_meta"]
	if newMeta && oldMeta {
		return receipt, errors.New("cellstore: mixed offline migration metadata")
	}
	if !newMeta && !oldMeta {
		return receipt, errors.New("cellstore: missing offline migration metadata")
	}
	if nativeTarget && oldMeta && offlineHasServiceSchema(objects, class) {
		class, err = completeLegacyExport(ctx, conn, class, objects)
		if err != nil {
			return receipt, err
		}
		objects, err = offlineSchemaObjects(ctx, conn)
		if err != nil {
			return receipt, err
		}
	}
	var extensionOwned []string
	if len(extensions) > 0 {
		extensionOwned, err = extensions[0].Validate(ctx, conn, newMeta)
		if err != nil {
			return receipt, err
		}
	}
	if err := offlineValidateSchema(objects, class, newMeta, extensionOwned...); err != nil {
		return receipt, err
	}
	hasService := offlineHasServiceSchema(objects, class)
	if hasService {
		prefix := ""
		if newMeta {
			prefix = "_cf_"
		}
		kind := "timer"
		if class == "__queue__" {
			kind = "queue"
			var count int
			if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM `+prefix+`queue_meta WHERE key='idempotency-v1'`).Scan(&count); err != nil {
				return receipt, err
			}
			if count != 1 {
				return receipt, errors.New("cellstore: unfinished queue idempotency upgrade")
			}
		}
		kinds := []string{kind}
		if _, ok := objects[prefix+"timers"]; ok && kind == "queue" {
			kinds = append(kinds, "timer")
		}
		for _, kind := range kinds {
			var count int
			if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM `+prefix+`schedule_outbox WHERE kind=? AND revision>=1 AND acknowledged>=0 AND acknowledged<=revision`, kind).Scan(&count); err != nil {
				return receipt, err
			}
			if count != 1 {
				return receipt, errors.New("cellstore: missing or invalid service outbox counter")
			}
		}
	}
	meta := "cell_meta"
	if newMeta {
		meta = "_cf_cell_meta"
	}
	var text string
	if err := conn.QueryRowContext(ctx, `SELECT v FROM `+meta+` WHERE k='txid'`).Scan(&text); err != nil {
		return receipt, err
	}
	want := OfflineMigrationReceipt{Format: 1, Class: class, Baseline: baseline, TXID: baseline + 1}
	if newMeta {
		if err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k=?`, offlineReceiptKey).Scan(&text); err != nil {
			return receipt, err
		}
		if err := json.Unmarshal([]byte(text), &receipt); err != nil || receipt != want {
			return OfflineMigrationReceipt{}, errors.New("cellstore: offline migration receipt mismatch")
		}
		if err := conn.QueryRowContext(ctx, `SELECT v FROM _cf_cell_meta WHERE k='txid'`).Scan(&text); err != nil {
			return OfflineMigrationReceipt{}, err
		}
		if text != strconv.FormatUint(receipt.TXID, 10) {
			return OfflineMigrationReceipt{}, errors.New("cellstore: migration receipt no longer at current txid")
		}
		// Read-only retry: release the write reservation without a WAL commit.
		if _, err := conn.ExecContext(ctx, "ROLLBACK"); err != nil {
			return OfflineMigrationReceipt{}, err
		}
		finished = true
		return receipt, nil
	}
	if text != strconv.FormatUint(baseline, 10) {
		return receipt, errors.New("cellstore: offline migration baseline mismatch")
	}
	var markers int
	if err := conn.QueryRowContext(ctx, `SELECT count(*) FROM cell_meta WHERE k=?`, offlineReceiptKey).Scan(&markers); err != nil {
		return receipt, err
	}
	if markers != 0 {
		return receipt, errors.New("cellstore: legacy metadata contains migration receipt")
	}
	if readonly {
		return receipt, nil // deferred ROLLBACK releases the read snapshot
	}
	// SQLite rewrites references and autoindex names itself. Unknown host
	// dependencies have already been rejected; never text-replace SQL bodies.
	for _, name := range []string{"kv", "cell_meta", "__cellhive_d1_imports"} {
		if _, ok := objects[name]; !ok {
			continue
		}
		if _, err := conn.ExecContext(ctx, `ALTER TABLE "`+name+`" RENAME TO "`+offlineTarget(name)+`"`); err != nil {
			return receipt, err
		}
	}
	if _, err := conn.ExecContext(ctx, `DROP INDEX kv_expires; CREATE INDEX _cf_kv_expires ON _cf_kv(expires_ms) WHERE expires_ms > 0`); err != nil {
		return receipt, err
	}
	if class == "__d1__" {
		if _, err := conn.ExecContext(ctx, `DROP TABLE IF EXISTS __cellhive_migration_hashes; DROP TABLE IF EXISTS __cellhive_migration_hashes_v2`); err != nil {
			return receipt, err
		}
	}
	if hasService {
		if err := offlineMigrateServiceSchema(ctx, conn, class, objects); err != nil {
			return receipt, err
		}
	}
	if len(extensions) > 0 {
		if err := extensions[0].Migrate(ctx, conn); err != nil {
			return receipt, err
		}
		converted, err := offlineSchemaObjects(ctx, conn)
		if err != nil {
			return receipt, err
		}
		convertedOwned, err := extensions[0].Validate(ctx, conn, true)
		if err != nil {
			return receipt, err
		}
		if err := offlineValidateSchema(converted, class, true, convertedOwned...); err != nil {
			return receipt, err
		}
	}
	if nativeTarget {
		if _, err := conn.ExecContext(ctx, `DROP TABLE _cf_cell_meta; DROP INDEX _cf_kv_expires;`+nativeExpiryIndexSQL); err != nil {
			return receipt, err
		}
		if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
			return receipt, err
		}
		finished = true
		return OfflineMigrationReceipt{}, nil
	}
	receiptJSON, err := json.Marshal(want)
	if err != nil {
		return receipt, err
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _cf_cell_meta(k,v) VALUES(?,?)`, offlineReceiptKey, string(receiptJSON)); err != nil {
		return receipt, err
	}
	result, err := conn.ExecContext(ctx, `UPDATE _cf_cell_meta SET v=? WHERE k='txid' AND v=?`, strconv.FormatUint(want.TXID, 10), strconv.FormatUint(baseline, 10))
	if err != nil {
		return receipt, err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return receipt, errors.New("cellstore: migration txid update did not affect one row")
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return receipt, err
	}
	finished = true
	return want, nil
}

type offlineSchemaObject struct{ kind, name, parent, sql string }

func offlineSchemaObjects(ctx context.Context, conn *sql.Conn) (map[string]offlineSchemaObject, error) {
	rows, err := conn.QueryContext(ctx, `SELECT type,name,tbl_name,coalesce(sql,'') FROM main.sqlite_schema ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	objects := make(map[string]offlineSchemaObject)
	for rows.Next() {
		var o offlineSchemaObject
		if err := rows.Scan(&o.kind, &o.name, &o.parent, &o.sql); err != nil {
			return nil, err
		}
		key := asciiLower(o.name)
		if existing, ok := objects[key]; ok {
			// SQLite triggers have a separate name namespace. Preserve both
			// unrelated objects, while the dependency pass still checks each.
			if o.kind == "trigger" {
				key = "trigger\x00" + key
			} else if existing.kind == "trigger" {
				objects["trigger\x00"+key] = existing
			} else {
				return nil, fmt.Errorf("cellstore: ambiguous schema object %q", o.name)
			}
		}
		objects[key] = o
	}
	return objects, rows.Err()
}

const offlineD1HashSchema = `CREATE TABLE __cellhive_migration_hashes_v2(table_name TEXT NOT NULL,name TEXT NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(table_name,name))`

// RemoveNativeD1MigrationHashes operates on a private, offline native D1 image.
func RemoveNativeD1MigrationHashes(ctx context.Context, conn *sql.Conn) (bool, error) {
	const name = "_cf_migration_hashes_v2"
	objects, err := offlineSchemaObjects(ctx, conn)
	if err != nil {
		return false, err
	}
	obj, exists := objects[name]
	if !exists {
		return false, nil
	}
	if obj.kind != "table" || offlineSchemaShape(obj.sql) != offlineSchemaShape(offlineD1HashSchema) {
		return false, fmt.Errorf("cellstore: unsupported table shape %q", name)
	}
	for key, other := range objects {
		if key == name || (other.kind == "index" && other.sql == "" && strings.HasPrefix(key, "sqlite_autoindex_")) {
			continue
		}
		if asciiLower(other.parent) == name {
			return false, fmt.Errorf("cellstore: unknown host dependency %q", other.name)
		}
		for _, token := range sqlPolicyTokens(other.sql) {
			if asciiLower(token) == name {
				return false, fmt.Errorf("cellstore: unknown schema dependency %q", other.name)
			}
		}
	}
	_, err = conn.ExecContext(ctx, `DROP TABLE _cf_migration_hashes_v2`)
	return err == nil, err
}

func offlineTarget(name string) string {
	return "_cf_" + strings.TrimPrefix(name, "__cellhive_")
}

// Only known schema shapes are accepted. Rejecting harmless but unfamiliar
// variants is intentional: this is a one-time maintenance format converter.
func offlineValidateSchema(objects map[string]offlineSchemaObject, class string, migrated bool, extensionOwned ...string) error {
	definitions := map[string]string{
		"kv":        `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0)`,
		"cell_meta": `CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)`,
	}
	if class == "__d1__" {
		definitions["__cellhive_migration_hashes"] = `CREATE TABLE __cellhive_migration_hashes(name TEXT PRIMARY KEY,sha256 TEXT NOT NULL)`
		definitions["__cellhive_migration_hashes_v2"] = offlineD1HashSchema
		definitions["__cellhive_d1_imports"] = `CREATE TABLE __cellhive_d1_imports(digest TEXT PRIMARY KEY,applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)`
	}
	owned := make(map[string]bool)
	serviceOwned, serviceAllowed, err := offlineValidateServiceSchema(objects, class, migrated)
	if err != nil {
		return err
	}
	for name := range serviceOwned {
		owned[name] = true
	}
	for _, name := range extensionOwned {
		name = asciiLower(name)
		if name == "kv" || name == "cell_meta" || name == "kv_expires" || name == "_cf_kv" || name == "_cf_cell_meta" || name == "_cf_kv_expires" {
			return errors.New("cellstore: extension claims common object")
		}
		if _, ok := objects[name]; !ok {
			return fmt.Errorf("cellstore: extension claims missing object %q", name)
		}
		if _, duplicate := objects["trigger\x00"+name]; duplicate {
			return fmt.Errorf("cellstore: ambiguous extension object %q", name)
		}
		owned[name] = true
	}
	for old, definition := range definitions {
		name := old
		if migrated {
			name = offlineTarget(old)
		}
		owned[name] = true
		obj, ok := objects[name]
		if migrated {
			if _, exists := objects[old]; exists {
				return fmt.Errorf("cellstore: legacy object %q in migrated schema", old)
			}
			if old == "__cellhive_migration_hashes" && ok {
				return errors.New("cellstore: obsolete D1 ledger in migrated schema")
			}
		}
		if !ok {
			if old == "kv" || old == "cell_meta" {
				return fmt.Errorf("cellstore: missing host table %q", name)
			}
			continue
		}
		if obj.kind != "table" || offlineSchemaShape(obj.sql) != offlineSchemaShape(definition) {
			return fmt.Errorf("cellstore: unsupported table shape %q", name)
		}
	}
	indexName, tableName := "kv_expires", "kv"
	if migrated {
		indexName, tableName = "_cf_kv_expires", "_cf_kv"
	}
	index, ok := objects[indexName]
	if !ok || index.kind != "index" || asciiLower(index.parent) != tableName || offlineSchemaShape(index.sql) != offlineSchemaShape(`CREATE INDEX kv_expires ON `+tableName+`(expires_ms) WHERE expires_ms > 0`) {
		return errors.New("cellstore: unsupported KV expiry index")
	}
	for name, obj := range objects {
		if owned[name] || serviceAllowed[name] || name == indexName {
			continue
		}
		if strings.HasPrefix(asciiLower(obj.name), "_cf_") || strings.HasPrefix(asciiLower(obj.name), "__cellhive_") {
			return fmt.Errorf("cellstore: conflicting reserved schema object %q", obj.name)
		}
		if strings.HasPrefix(name, "sqlite_autoindex_") && obj.kind == "index" && obj.sql == "" {
			continue
		}
		if owned[asciiLower(obj.parent)] {
			return fmt.Errorf("cellstore: unknown host dependency %q", obj.name)
		}
		// Conservatively reject even quoted/literal mentions of host objects.
		// Unrelated tenant indexes/views/triggers/FTS remain byte-for-byte intact.
		for _, token := range sqlPolicyTokens(obj.sql) {
			if owned[asciiLower(token)] {
				return fmt.Errorf("cellstore: unknown schema dependency %q", obj.name)
			}
		}
		if class != "__d1__" && class != "__control__" && obj.kind == "table" && !strings.HasPrefix(name, "sqlite_") {
			return fmt.Errorf("cellstore: unexpected table %q in class %q", obj.name, class)
		}
	}
	return nil
}

var offlineSchemaHeader = regexp.MustCompile("(?i)^CREATE\\s+(?:TABLE|INDEX)\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(?:\"(?:[^\"]|\"\")*\"|`[^`]*`|\\[[^\\]]*\\]|[a-z_][a-z0-9_]*)")

func offlineSchemaShape(text string) string {
	// The authorization tokenizer deliberately discards quoting. That is unsafe
	// for shape checks: BLOB "NOT" "NULL" is a nullable type, not NOT NULL.
	// Accept quoted object names (SQLite emits them on ALTER), but reject quoted
	// bodies until a specific historic schema variant is explicitly supported.
	header := offlineSchemaHeader.FindStringIndex(text)
	if header == nil || strings.ContainsAny(text[header[1]:], "\"'`[") {
		return ""
	}
	tokens := sqlPolicyTokens(text)
	for i := range tokens {
		tokens[i] = asciiLower(tokens[i])
	}
	// sqlite_schema normally strips IF NOT EXISTS; accept both serializations.
	if len(tokens) > 5 && tokens[2] == "if" && tokens[3] == "not" && tokens[4] == "exists" {
		tokens = append(tokens[:2], tokens[5:]...)
	}
	if len(tokens) > 2 {
		tokens[2] = "<name>"
	}
	if len(tokens) > 0 && tokens[len(tokens)-1] == ";" {
		tokens = tokens[:len(tokens)-1]
	}
	return strings.Join(tokens, " ")
}
