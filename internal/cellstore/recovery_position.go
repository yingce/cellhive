package cellstore

import (
	"context"
	"database/sql"
	"errors"
	"net/url"

	"cellhive/internal/cell"
)

// RecoveryPosition is assigned only by verified image recovery before the Cell
// is published. Zero means no verified existing chain was adopted; it is never
// synthesized from a local SQL watermark or a directory's newest LTX filename.
func (c *Cell) RecoveryPosition() cell.LTXPosition { return c.recoveredPosition }

// RequireNativeImage checks an existing image before replacing local evidence
// or publishing the privately restored file. Never bootstrap an old database.
func RequireNativeImage(ctx context.Context, path string) error {
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open(DriverName, uri.String())
	if err != nil {
		return err
	}
	defer db.Close()
	format, err := DetectSchemaFormat(ctx, db)
	if err != nil {
		return err
	}
	if format != SchemaNative {
		return ErrMigrationRequired
	}
	return nil
}

// ErrLocalWithoutChain means replay completed and no durable chain exists,
// but local files remain. Only an independently verified bootstrap can reopen.
var ErrLocalWithoutChain = errors.New("cellstore: local evidence without verified recovery chain")

func checkEmptyNativeKV(ctx context.Context, path string) error {
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open(DriverName, uri.String())
	if err != nil {
		return err
	}
	defer db.Close()
	format, err := DetectSchemaFormat(ctx, db)
	if err != nil {
		return err
	}
	if format != SchemaNative {
		return ErrLocalWithoutChain
	}
	var empty bool
	// Check the unfiltered tree, including expired entries. Any service object
	// (including a timer) makes this a database with local evidence.
	err = db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM _cf_kv)
        AND (SELECT count(*) FROM sqlite_schema)=3
        AND EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND tbl_name='_cf_kv'
                   AND name='sqlite_autoindex__cf_kv_1' AND sql IS NULL)
        AND (SELECT user_version FROM pragma_user_version)=0
        AND (SELECT application_id FROM pragma_application_id)=0`).Scan(&empty)
	if err != nil {
		return err
	}
	if !empty {
		return ErrLocalWithoutChain
	}
	return nil
}
