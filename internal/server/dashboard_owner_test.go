package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDashboardForwardedOwnerAvailability(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		contentType string
		body        string
		wantStatus  int
		wantCode    string
	}{
		{"old mux", 404, "text/plain; charset=utf-8", "404 page not found\n", 503, "dashboard_owner_upgrade_required"},
		{"real missing resource", 404, "application/json", `{"error":"not_found"}`, 0, ""},
		{"different plain body", 404, "text/plain", "not found by the handler\n", 0, ""},
		{"long plain body", 404, "text/plain", "404 page not found\nextra content", 0, ""},
		{"cache validation", 304, "", "", 0, ""},
		{"redirect", 307, "text/plain", "", 502, "dashboard_owner_redirect"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := &http.Response{StatusCode: tt.status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tt.body))}
			response.Header.Set("Content-Type", tt.contentType)
			w := httptest.NewRecorder()
			if handled := dashboardOwnerUnavailable(w, response); handled != (tt.wantStatus != 0) {
				t.Fatalf("handled=%v", handled)
			}
			if tt.wantStatus != 0 {
				if w.Code != tt.wantStatus || !strings.Contains(w.Body.String(), tt.wantCode) {
					t.Fatalf("status=%d body=%s", w.Code, w.Body)
				}
			} else if body, err := io.ReadAll(response.Body); err != nil || string(body) != tt.body {
				t.Fatalf("original forwarded body=%q, err=%v", body, err)
			}
		})
	}
}
