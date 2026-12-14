package server

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"cellhive/internal/cellstore"
)

func (s *Server) handleKVEdit(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" || kvKeyTooLarge(key) {
		writeErr(w, http.StatusBadRequest, "invalid_key", "a valid KV key is required")
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	if s.forwardOrClaim(w, r, scope, nil) {
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		s.captureErr(w, err, "kv_open_failed")
		return
	}

	const textLimit = 128 << 10
	if r.Method == http.MethodGet {
		entry, err := c.GetKVSnapshot(r.Context(), key)
		if errors.Is(err, cellstore.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "not_found", "The key is missing or expired.")
			return
		}
		if err != nil {
			s.captureErr(w, err, "kv_read_failed")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, map[string]any{
			"value":     base64.StdEncoding.EncodeToString(entry.Value[:min(len(entry.Value), textLimit)]),
			"truncated": len(entry.Value) > textLimit, "metadata": base64.StdEncoding.EncodeToString(entry.Meta),
			"expires_ms": strconv.FormatInt(entry.ExpiresMs, 10), "revision": entry.Revision,
		})
		return
	}

	var edit cellstore.KVEdit
	if !decodeLimit(w, r, &edit, 8*textLimit) {
		return
	}
	revision, revisionErr := hex.DecodeString(edit.Revision)
	if revisionErr != nil || len(revision) != 32 || (edit.Value == nil && edit.Metadata == nil && edit.TTL == nil) {
		writeErr(w, http.StatusBadRequest, "invalid_kv_edit", "An edit requires a snapshot revision and at least one changed field.")
		return
	}
	if edit.Value != nil && len(*edit.Value) > textLimit {
		writeErr(w, http.StatusRequestEntityTooLarge, "value_too_large", "value exceeds 128 KiB")
		return
	}
	if edit.Metadata != nil && (len(*edit.Metadata) > kvMaxMetadataBytes || (*edit.Metadata != "" && !json.Valid([]byte(*edit.Metadata)))) {
		writeErr(w, http.StatusBadRequest, "bad_metadata", "metadata must be valid JSON within the KV metadata limit")
		return
	}
	if edit.TTL != nil && *edit.TTL != 0 && (*edit.TTL < 60 || *edit.TTL > int64((1<<63-1)/time.Second)) {
		writeErr(w, http.StatusBadRequest, "bad_expiration", "TTL must be zero to clear it or at least 60 seconds within the supported range")
		return
	}
	_, err = s.capturedWriteTxID(r.Context(), scope, func() (uint64, error) {
		return c.EditKV(r.Context(), key, edit)
	})
	if errors.Is(err, cellstore.ErrConditionFailed) {
		writeErr(w, http.StatusConflict, "kv_edit_conflict", "The key changed or expired. Reopen it before editing again.")
		return
	}
	if err != nil {
		s.captureErr(w, err, "kv_edit_failed")
		return
	}
	if edit.TTL != nil {
		s.syncKVExpiry(r.Context(), scope)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
