package cellstore

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strings"
)

// OpenImportAt prepares a private, validated SQLite upload for a NEW generic
// cell. Unlike OpenAt it may add current host tables to a plain SQLite image.
// It is not a migration or native workerd DO entrypoint. The caller must keep
// the staging file private and verify that the eventual target has no data.
func OpenImportAt(ctx context.Context, path string) (*Cell, error) {
	return OpenImportAtMode(ctx, path, false)
}

func OpenImportAtMode(ctx context.Context, path string, native bool) (*Cell, error) {
	u := url.URL{Scheme: "file", Path: path}
	db, err := sql.Open(DriverName, u.String()+"?mode=rw")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	format, formatErr := DetectSchemaFormat(ctx, db)
	if formatErr == nil {
		if format == SchemaLegacy || (native && format != SchemaNative) {
			return nil, ErrMigrationRequired
		}
	} else {
		rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_schema`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return nil, err
			}
			// Never repair a damaged host image or overwrite reserved objects.
			// Old host names are ambiguous in an unversioned import, so reject
			// them conservatively rather than silently resetting their txid.
			lower := strings.ToLower(name)
			if strings.HasPrefix(lower, "_cf_") || lower == "cell_meta" || lower == "kv" {
				rows.Close()
				return nil, fmt.Errorf("cellstore: ambiguous import schema %q: %w", name, formatErr)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if err := migrateFormat(ctx, db, native); err != nil {
			return nil, err
		}
	}
	if err := db.Close(); err != nil {
		return nil, err
	}
	return OpenAt(ctx, path)
}
