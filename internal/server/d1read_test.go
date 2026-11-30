package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"cellhive/internal/cell"
)

// A read can observe locally committed data before its proof. Returning a
// stable bookmark requires an after-read barrier even when SQL writes no WAL.
func TestD1ReadProvesBookmark(t *testing.T) {
	srv, _, _ := captureServer(t)
	var calls int64
	srv.Capture.Owner = func(context.Context, cell.Scope) (bool, uint64, error) {
		atomic.AddInt64(&calls, 1)
		return true, 1, nil
	}
	tok := mint(t, srv, "acme", "d1", "DB")
	h := srv.Handler()
	do := func(path, sqlText string) int {
		body, _ := json.Marshal(map[string]any{"sql": sqlText})
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr.Code
	}
	if code := do("/v1/d1/exec?ns=acme&db=DB", "CREATE TABLE t(a)"); code != http.StatusOK {
		t.Fatalf("exec = %d, want 200", code)
	}
	if atomic.LoadInt64(&calls) == 0 {
		t.Fatalf("mutation did not go through capture")
	}
	before := atomic.LoadInt64(&calls)
	if code := do("/v1/d1/query?ns=acme&db=DB", "SELECT 1"); code != http.StatusOK {
		t.Fatalf("read = %d, want 200", code)
	}
	if after := atomic.LoadInt64(&calls); after <= before {
		t.Fatalf("read skipped bookmark proof: owner checks %d -> %d", before, after)
	}
}
