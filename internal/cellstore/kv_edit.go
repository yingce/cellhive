package cellstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"
)

// KVSnapshot is the live value and metadata from one SQLite read.
type KVSnapshot struct {
	Value     []byte
	Meta      []byte
	ExpiresMs int64
	Revision  string
}

type kvSnapshotReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (c *Cell) readKVSnapshot(ctx context.Context, db kvSnapshotReader, key string, now int64) (KVSnapshot, error) {
	var entry KVSnapshot
	var updated int64
	err := db.QueryRowContext(ctx, `SELECT value,meta,expires_ms,updated_ms FROM _cf_kv
		WHERE key=? AND (expires_ms=0 OR expires_ms>?)`, key, now).
		Scan(&entry.Value, &entry.Meta, &entry.ExpiresMs, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return KVSnapshot{}, ErrNotFound
	}
	if err != nil {
		return KVSnapshot{}, err
	}
	hash := sha256.New()
	for _, n := range []int64{entry.ExpiresMs, updated, int64(len(entry.Value)), int64(len(entry.Meta))} {
		_, _ = hash.Write(binary.BigEndian.AppendUint64(nil, uint64(n)))
	}
	_, _ = hash.Write([]byte(c.Scope.String()))
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write([]byte(key))
	_, _ = hash.Write(entry.Value)
	_, _ = hash.Write(entry.Meta)
	entry.Revision = hex.EncodeToString(hash.Sum(nil))
	return entry, nil
}

func (c *Cell) GetKVSnapshot(ctx context.Context, key string) (KVSnapshot, error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	return c.readKVSnapshot(ctx, c.kvReadDB(), key, time.Now().UnixMilli())
}

// KVEdit carries only the fields to change. A zero TTL or empty metadata
// clears the field. A nil field preserves the existing value byte-for-byte.
type KVEdit struct {
	Revision string  `json:"revision"`
	Value    *string `json:"value"`
	Metadata *string `json:"metadata"`
	TTL      *int64  `json:"ttl_seconds"`
}

func (c *Cell) EditKV(ctx context.Context, key string, edit KVEdit) (uint64, error) {
	return c.Tx(ctx, func(tx *sql.Tx) error {
		entry, err := c.readKVSnapshot(ctx, tx, key, time.Now().UnixMilli())
		if errors.Is(err, ErrNotFound) || (err == nil && edit.Revision != entry.Revision) {
			return ErrConditionFailed
		}
		if err != nil {
			return err
		}
		now := time.Now().UnixMilli()
		// Recheck after scanning/hashing, before an edit can clear the expiry.
		if entry.ExpiresMs != 0 && entry.ExpiresMs <= now {
			return ErrConditionFailed
		}
		if edit.Value != nil {
			entry.Value = []byte(*edit.Value)
		}
		if edit.Metadata != nil {
			entry.Meta = nil
			if *edit.Metadata != "" {
				entry.Meta = []byte(*edit.Metadata)
			}
		}
		if edit.TTL != nil {
			entry.ExpiresMs = 0
			if *edit.TTL > 0 {
				entry.ExpiresMs = now + *edit.TTL*1000
			}
		}
		result, err := tx.ExecContext(ctx, `UPDATE _cf_kv SET value=?,meta=?,expires_ms=?,updated_ms=? WHERE key=?
			AND (expires_ms=0 OR expires_ms>CAST(unixepoch('subsec')*1000 AS INTEGER))`,
			entry.Value, entry.Meta, entry.ExpiresMs, now, key)
		if err != nil {
			return err
		}
		affected, err := result.RowsAffected()
		if err == nil && affected == 0 {
			return ErrConditionFailed
		}
		return err
	})
}

// KVValuePreviewBytes bounds the per-key value returned by Dashboard listings.
const KVValuePreviewBytes = 256

type KVPreviewEntry struct {
	KVEntry
	Preview []byte
}

func (c *Cell) ListMetaWithPreview(ctx context.Context, prefix, after string, limit int) ([]KVPreviewEntry, error) {
	c.kvReadMu.RLock()
	defer c.kvReadMu.RUnlock()
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	lo := prefix
	if after != "" {
		lo = after + "\x00"
	}
	q := `SELECT key, meta, expires_ms, substr(CAST(value AS BLOB), 1, ?) FROM _cf_kv WHERE key >= ? AND (expires_ms=0 OR expires_ms>?)`
	args := []any{KVValuePreviewBytes + 1, lo, time.Now().UnixMilli()}
	if hi, ok := prefixUpperBound(prefix); ok {
		q += ` AND key < ?`
		args = append(args, hi)
	}
	q += ` ORDER BY key ASC LIMIT ?`
	args = append(args, limit)
	rows, err := c.kvReadDB().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []KVPreviewEntry
	for rows.Next() {
		var e KVPreviewEntry
		if err := rows.Scan(&e.Key, &e.Meta, &e.ExpiresMs, &e.Preview); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
