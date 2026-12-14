//go:build cellhive_dashboard

package server

import (
	"net/http"
	"regexp"
	"strings"
	"testing"
)

func TestDashboardEmbeddedUI(t *testing.T) {
	s := newScopeServer(t)
	h := s.AdminHandler()
	if got := do(t, h, "GET", "/admin", "", nil); got.Code != http.StatusTemporaryRedirect || got.Header().Get("Location") != "/admin/" {
		t.Fatalf("admin redirect = %d, %q", got.Code, got.Header().Get("Location"))
	}
	page := do(t, h, "GET", "/admin/namespaces/acme/d1/db", "", nil)
	if page.Code != 200 || !strings.Contains(page.Body.String(), "CellHive Admin") || page.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("embedded dashboard shell = %d: %s", page.Code, page.Body)
	}
	nonce := regexp.MustCompile(`name="editor-style-nonce" content="([0-9a-f]{32})"`).FindStringSubmatch(page.Body.String())
	if len(nonce) != 2 || !strings.Contains(page.Header().Get("Content-Security-Policy"), "'nonce-"+nonce[1]+"'") {
		t.Fatal("missing editor CSP nonce or page/header mismatch")
	}
	paths := regexp.MustCompile(`/admin/assets/[^"]+\.(js|css)`).FindAllString(page.Body.String(), -1)
	if len(paths) != 2 {
		t.Fatalf("embedded JS and CSS paths = %v", paths)
	}
	for _, path := range paths {
		asset := do(t, h, "GET", path, "", nil)
		if asset.Code != 200 || asset.Body.Len() == 0 || strings.Contains(asset.Header().Get("Content-Type"), "text/html") {
			t.Fatalf("embedded asset %s = %d", path, asset.Code)
		}
	}
	if got := do(t, h, "GET", "/admin/assets/missing.js", "", nil); got.Code != 404 {
		t.Fatalf("missing asset status = %d", got.Code)
	}
	if got := do(t, h, "GET", "/v1/control/apps", "", nil); got.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated admin API status = %d", got.Code)
	}
	if got := do(t, s.Handler(), "GET", "/admin/", "", nil); got.Code != 404 {
		t.Fatalf("dashboard exposed by the internal listener: %d", got.Code)
	}
}
