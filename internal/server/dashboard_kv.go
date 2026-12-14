package server

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cellhive/internal/cellstore"
)

func (s *Server) handleDashboardKVKeys(w http.ResponseWriter, r *http.Request) {
	if s.Store == nil {
		writeErr(w, 503, "no_store", "cellstore not configured")
		return
	}
	sc, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	if s.forwardRead(w, r, sc, nil) {
		return
	}
	c, err := s.Store.Cell(r.Context(), sc)
	if err != nil {
		s.captureErr(w, err, "kv_open_failed")
		return
	}
	q := r.URL.Query()
	rows, err := c.ListMetaWithPreview(r.Context(), q.Get("prefix"), q.Get("cursor"), dashboardPageSize+1)
	if err != nil {
		s.captureErr(w, err, "list_failed")
		return
	}
	rows, cursor := dashboardPage(rows, func(e cellstore.KVPreviewEntry) string { return e.Key })
	items := make([]map[string]any, 0, len(rows))
	for _, e := range rows {
		n := min(len(e.Preview), cellstore.KVValuePreviewBytes)
		item := map[string]any{"name": e.Key,
			"value_preview":   base64.StdEncoding.EncodeToString(e.Preview[:n]),
			"value_truncated": n < len(e.Preview),
		}
		if len(e.Meta) > 0 {
			var metadata any
			if err := json.Unmarshal(e.Meta, &metadata); err == nil {
				item["metadata"] = metadata
			} else {
				item["metadata"] = base64.StdEncoding.EncodeToString(e.Meta)
			}
		}
		if e.ExpiresMs > 0 {
			item["expiration"] = e.ExpiresMs / 1000
		}
		items = append(items, item)
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]any{"success": true, "result": items, "result_info": map[string]string{"cursor": cursor}})
}
