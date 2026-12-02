package server

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"cellhive/internal/artifacts"
	"cellhive/internal/bearertoken"
)

func TestCloudflareMultipartPreservesModuleGraph(t *testing.T) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("metadata", `{"main_module":"entry.mjs"}`); err != nil {
		t.Fatal(err)
	}
	for _, part := range []struct{ name, kind, content string }{
		{"entry.mjs", "application/javascript+module", `export { default } from "./chunks/feature.mjs";`},
		{"chunks/feature.mjs", "application/javascript+module", `export default {};`},
		{"other/feature.mjs", "application/javascript+module", `export const other = true;`},
		{"entry.mjs.map", "application/source-map", "{}"},
	} {
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", `form-data; name="`+part.name+`"; filename="`+part.name+`"`)
		h.Set("Content-Type", part.kind)
		w, err := form.CreatePart(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(part.content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := form.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "/scripts/api", &body)
	req.Header.Set("Content-Type", form.FormDataContentType())
	_, data, err := parseCloudflareWorkerMultipart(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, ok := bytes.CutPrefix(data, []byte("// cellhive multipart bundle v1\n"))
	if !ok {
		t.Fatal("expected a multipart bundle")
	}
	var got struct {
		Main    string            `json:"main"`
		Modules map[string]string `json:"modules"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Main != "entry.mjs" || len(got.Modules) != 3 ||
		got.Modules["chunks/feature.mjs"] != "export default {};" ||
		got.Modules["other/feature.mjs"] != "export const other = true;" {
		t.Fatalf("multipart bundle = %+v", got)
	}
}

func cfUploadMetadata(t *testing.T, s *Server, metadata string, includeModule bool) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	p, _ := mw.CreateFormField("metadata")
	_, _ = p.Write([]byte(metadata))
	if includeModule {
		m, _ := mw.CreateFormFile("worker.js", "worker.js")
		_, _ = m.Write([]byte("export default { fetch() { return new Response('cf') } }"))
	}
	_ = mw.Close()
	r := httptest.NewRequest(http.MethodPut, "/client/v4/accounts/acme/workers/scripts/api", &body)
	r.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
	r.Header.Set("Content-Type", mw.FormDataContentType())
	rr := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rr, r)
	return rr
}

func seedAssets(t *testing.T, s *Server, ns, worker string) string {
	t.Helper()
	st := s.artifactStore()
	if st == nil {
		t.Fatal("artifact store unavailable")
	}
	manifest := []byte(`{"index.html":{"hash":"h1","size":5}}`)
	token := artifacts.Hash(manifest)
	if _, err := st.PutAssetAt(t.Context(), ns, worker, token, wranglerManifestPath, manifest); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutAssetAt(t.Context(), ns, worker, token, "index.html", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	return token
}

func TestCloudflareAssetsBindingDeploys(t *testing.T) {
	s := newControlServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	token := seedAssets(t, s, "acme", "api")
	jwt, err := s.signAssetsClaim(wranglerAssetsClaim{NS: "acme", Worker: "api", Token: token, Exp: time.Now().Add(time.Hour).Unix(), IssuedAt: time.Now().Unix(), Subject: "test", ParentIssuer: "token/admin"})
	if err != nil {
		t.Fatal(err)
	}
	meta := map[string]any{
		"main_module": "worker.js", "compatibility_date": "2026-09-23",
		"bindings": []any{map[string]any{"type": "assets", "name": "ASSETS"}},
		"assets": map[string]any{"jwt": jwt, "config": map[string]any{
			"binding": "ASSETS", "not_found_handling": "single-page-application", "run_worker_first": []string{"/api/*"},
		}},
	}
	raw, _ := json.Marshal(meta)
	rr := cfUploadMetadata(t, s, string(raw), true)
	if rr.Code != http.StatusOK {
		t.Fatalf("deploy = %d %s", rr.Code, rr.Body.String())
	}
	view, ok, err := s.Control.WorkerEnv(t.Context(), "acme", "api")
	if err != nil || !ok {
		t.Fatalf("worker env: %v %v", ok, err)
	}
	if view.AssetsSHA != token || view.Assets == nil || view.Assets.Binding != "ASSETS" ||
		len(view.Assets.RunWorkerFirstPaths) != 1 || view.Assets.RunWorkerFirstPaths[0] != "/api/*" {
		t.Fatalf("assets = %+v sha=%q", view.Assets, view.AssetsSHA)
	}
	found := false
	for _, b := range view.Bindings {
		if b.Type == "assets" && b.Name == "ASSETS" && b.ID == token {
			found = true
		}
	}
	if !found {
		t.Fatalf("assets binding was not injected with the token: %+v", view.Bindings)
	}
}

func TestCloudflareAssetsOnlyDeploys(t *testing.T) {
	s := newControlServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	token := seedAssets(t, s, "acme", "api")
	jwt, err := s.signAssetsClaim(wranglerAssetsClaim{NS: "acme", Worker: "api", Token: token, Exp: time.Now().Add(time.Hour).Unix(), IssuedAt: time.Now().Unix(), Subject: "test", ParentIssuer: "token/admin"})
	if err != nil {
		t.Fatal(err)
	}
	meta := map[string]any{
		"compatibility_date": "2026-09-23",
		"assets": map[string]any{"jwt": jwt, "config": map[string]any{
			"not_found_handling": "single-page-application",
		}},
	}
	raw, _ := json.Marshal(meta)
	rr := cfUploadMetadata(t, s, string(raw), false)
	if rr.Code != http.StatusOK {
		t.Fatalf("assets-only deploy = %d %s", rr.Code, rr.Body.String())
	}
	view, ok, err := s.Control.WorkerEnv(t.Context(), "acme", "api")
	if err != nil || !ok || view.Assets == nil || !view.Assets.AssetsOnly || view.AssetsSHA != token {
		t.Fatalf("assets-only view = %+v %v %v", view, ok, err)
	}
}

func TestCloudflareAssetsBindingRejectsMismatch(t *testing.T) {
	s := newControlServer(t)
	meta := map[string]any{
		"main_module": "worker.js", "compatibility_date": "2026-09-23",
		"bindings": []any{map[string]any{"type": "assets", "name": "OTHER"}},
		"assets":   map[string]any{"jwt": "x", "config": map[string]any{"binding": "ASSETS"}},
	}
	raw, _ := json.Marshal(meta)
	rr := cfUploadMetadata(t, s, string(raw), true)
	if rr.Code != http.StatusBadRequest || !bytes.Contains(rr.Body.Bytes(), []byte(`"invalid_binding"`)) || !bytes.Contains(rr.Body.Bytes(), []byte("OTHER")) || !bytes.Contains(rr.Body.Bytes(), []byte("ASSETS")) {
		t.Fatalf("mismatch = %d %s", rr.Code, rr.Body.String())
	}
}

func TestCloudflareUnsupportedBindingCode(t *testing.T) {
	s := newControlServer(t)
	meta := `{"main_module":"worker.js","compatibility_date":"2026-09-23","bindings":[{"type":"foo","name":"X"}]}`
	rr := cfUploadMetadata(t, s, meta, true)
	if rr.Code != http.StatusBadRequest || !bytes.Contains(rr.Body.Bytes(), []byte(`"unsupported_binding"`)) || !bytes.Contains(rr.Body.Bytes(), []byte("foo")) {
		t.Fatalf("unsupported binding = %d %s", rr.Code, rr.Body.String())
	}
}

func TestCloudflareJWTNamespaceAuthorization(t *testing.T) {
	s := newControlServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Control.CreateApp(t.Context(), "other", "test"); err != nil {
		t.Fatal(err)
	}
	token := testNamespaceJWT(t, s, "tenant@corp", "acme")
	do := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		rr := httptest.NewRecorder()
		s.AdminHandler().ServeHTTP(rr, r)
		return rr
	}
	if rr := do("/client/v4/accounts/acme/workers/scripts/api/settings"); rr.Code == http.StatusForbidden || rr.Code == http.StatusUnauthorized {
		t.Fatalf("allowed namespace was rejected: %d %s", rr.Code, rr.Body.String())
	}
	if rr := do("/client/v4/accounts/other/workers/scripts/api/settings"); rr.Code != http.StatusForbidden {
		t.Fatalf("other namespace = %d %s", rr.Code, rr.Body.String())
	}
	for _, path := range []string{"/client/v4/accounts/acme/storage/kv/namespaces", "/client/v4/accounts/acme/d1/database", "/client/v4/accounts/acme/r2/buckets"} {
		if rr := do(path); rr.Code == http.StatusForbidden || rr.Code == http.StatusUnauthorized {
			t.Fatalf("resource path %s rejected for allowed namespace: %d %s", path, rr.Code, rr.Body.String())
		}
	}
	for _, path := range []string{"/client/v4/accounts/other/storage/kv/namespaces", "/client/v4/accounts/other/d1/database", "/client/v4/accounts/other/r2/buckets"} {
		if rr := do(path); rr.Code != http.StatusForbidden {
			t.Fatalf("resource path %s allowed for other namespace: %d %s", path, rr.Code, rr.Body.String())
		}
	}
	accounts := do("/client/v4/accounts")
	if accounts.Code != http.StatusOK || strings.Contains(accounts.Body.String(), `"id":"other"`) || !strings.Contains(accounts.Body.String(), `"id":"acme"`) {
		t.Fatalf("account list leaked namespaces: %d %s", accounts.Code, accounts.Body.String())
	}
	kid, _ := bearertoken.PeekKeyID(token)
	key, _ := s.jwtKey(kid)
	expired, err := bearertoken.Mint(key, kid, bearertoken.Claims{Ver: 1, Type: "namespace", Audience: "cellhive", Subject: "tenant@corp", Namespaces: []string{"acme"}, IssuedAt: time.Now().Add(-2 * time.Minute).Unix(), ExpiresAt: time.Now().Add(-time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/client/v4/accounts/acme/workers/scripts/api/settings", nil)
	r.Header.Set("Authorization", "Bearer "+expired)
	rr := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rr, r)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expired JWT = %d %s", rr.Code, rr.Body.String())
	}
}

func TestDecodeAssetsBindingAdoptsWranglerName(t *testing.T) {
	var out cloudflareWorkerMetadata
	meta := `{"main_module":"worker.js","bindings":[{"type":"assets","name":"ASSETS"}],"assets":{"jwt":"x","config":{"not_found_handling":"single-page-application"}}}`
	if err := decodeCloudflareMetadata([]byte(meta), &out); err != nil {
		t.Fatal(err)
	}
	if out.Assets == nil || out.Assets.Binding != "ASSETS" {
		t.Fatalf("assets = %+v", out.Assets)
	}
	if len(out.Bindings) != 0 {
		t.Fatalf("assets binding should be injected by control, got %+v", out.Bindings)
	}
}
