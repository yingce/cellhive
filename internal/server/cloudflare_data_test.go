package server

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cellhive/internal/scopedtoken"
)

func createdD1UUID(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	var data struct {
		Result struct {
			UUID string `json:"uuid"`
		}
	}
	if err := json.Unmarshal(response.Body.Bytes(), &data); err != nil || len(data.Result.UUID) != 36 || data.Result.UUID[14] != '4' {
		t.Fatalf("D1 create did not return a UUID v4: %s (%v)", response.Body.String(), err)
	}
	return data.Result.UUID
}

func TestCloudflareDataPlaneMatchesNativeBindings(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.AdminToken = "admin-tok"
	h := s.AdminHandler()
	call := func(method, path string, body []byte) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	base := "/client/v4/accounts/acme"
	var d1ID string
	for _, item := range []struct{ path, body string }{
		{"/d1/database", `{"name":"main"}`},
		{"/storage/kv/namespaces", `{"title":"KV"}`},
		{"/r2/buckets", `{"name":"bucket"}`},
	} {
		rr := call(http.MethodPost, base+item.path, []byte(item.body))
		if rr.Code != 200 {
			t.Fatalf("create %s = %d: %s", item.path, rr.Code, rr.Body.String())
		}
		if item.path == "/d1/database" {
			d1ID = createdD1UUID(t, rr)
		}
	}
	d1Path := base + "/d1/database/" + d1ID + "/query"
	for _, sql := range []string{"CREATE TABLE witness(v TEXT); INSERT INTO witness VALUES ('one');", "SELECT v FROM witness"} {
		body, _ := json.Marshal(map[string]string{"sql": sql})
		rr := call(http.MethodPost, d1Path, body)
		if rr.Code != 200 || !strings.Contains(rr.Body.String(), `"success":true`) {
			t.Fatalf("d1 query = %d: %s", rr.Code, rr.Body.String())
		}
		if strings.HasPrefix(sql, "SELECT") && !strings.Contains(rr.Body.String(), `"v":"one"`) {
			t.Fatalf("d1 rows = %s", rr.Body.String())
		}
	}
	pragma := call(http.MethodPost, d1Path, []byte(`{"sql":"PRAGMA table_info(witness)"}`))
	if pragma.Code != 200 || !strings.Contains(pragma.Body.String(), `"name":"v"`) {
		t.Fatalf("d1 pragma = %d: %s", pragma.Code, pragma.Body.String())
	}
	kv, err := s.Control.GetResource(t.Context(), "acme", "kv", "KV")
	if err != nil {
		t.Fatal(err)
	}
	kvPath := base + "/storage/kv/namespaces/" + kv.ID
	if rr := call(http.MethodPut, kvPath+"/values/a", []byte("hello")); rr.Code != 200 {
		t.Fatalf("kv put = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodGet, kvPath+"/values/a", nil); rr.Code != 200 || rr.Body.String() != "hello" {
		t.Fatalf("kv get = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodGet, kvPath+"/keys", nil); rr.Code != 200 || !strings.Contains(rr.Body.String(), `"name":"a"`) {
		t.Fatalf("kv keys = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodDelete, kvPath+"/values/a", nil); rr.Code != 200 {
		t.Fatalf("kv delete = %d: %s", rr.Code, rr.Body.String())
	}
	r2Path := base + "/r2/buckets/bucket/objects/dir/a.txt"
	if rr := call(http.MethodPut, r2Path, []byte("r2 bytes")); rr.Code != 200 {
		t.Fatalf("r2 put = %d: %s", rr.Code, rr.Body.String())
	}
	metaReq := httptest.NewRequest(http.MethodPut, r2Path, bytes.NewReader([]byte("r2 bytes")))
	metaReq.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
	metaReq.Header.Set("Content-Type", "text/plain")
	metaResponse := httptest.NewRecorder()
	h.ServeHTTP(metaResponse, metaReq)
	if metaResponse.Code != 200 {
		t.Fatalf("r2 metadata put = %d: %s", metaResponse.Code, metaResponse.Body.String())
	}
	bucket, err := s.Control.GetResource(t.Context(), "acme", "r2", "bucket")
	if err != nil {
		t.Fatal(err)
	}
	storedMeta, err := s.R2.GetMeta(t.Context(), "acme", bucket.ID, "dir/a.txt")
	if err != nil || storedMeta == nil || storedMeta.HTTP["contentType"] != "text/plain" {
		t.Fatalf("r2 metadata = %+v, %v", storedMeta, err)
	}
	if rr := call(http.MethodGet, r2Path, nil); rr.Code != 200 || rr.Body.String() != "r2 bytes" {
		t.Fatalf("r2 get = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodDelete, r2Path, nil); rr.Code != 200 {
		t.Fatalf("r2 delete = %d: %s", rr.Code, rr.Body.String())
	}
	// The public name follows the active registration. A token for the
	// deleted bucket still points at its original lifetime.
	if rr := call(http.MethodPut, r2Path, []byte("old object")); rr.Code != 200 {
		t.Fatalf("seed old bucket = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodDelete, base+"/r2/buckets/bucket", nil); rr.Code != 200 {
		t.Fatalf("revoke bucket = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodPost, base+"/r2/buckets", []byte(`{"name":"bucket"}`)); rr.Code != 200 {
		t.Fatalf("recreate bucket = %d: %s", rr.Code, rr.Body.String())
	}
	replacement, err := s.Control.GetResource(t.Context(), "acme", "r2", "bucket")
	if err != nil || replacement.ID == bucket.ID {
		t.Fatalf("replacement bucket = %+v, %v", replacement, err)
	}
	if rr := call(http.MethodGet, r2Path, nil); rr.Code != 404 {
		t.Fatalf("replacement must start empty: %d %s", rr.Code, rr.Body.String())
	}
	token, err := testBindingJWT(s, scopedtoken.Claims{
		Namespace: "acme", Kind: "r2", Name: bucket.ID, ExpiresMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/r2/object?ns=acme&bucket="+bucket.ID+"&key=dir/a.txt", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	stale := httptest.NewRecorder()
	s.Handler().ServeHTTP(stale, req)
	if stale.Code != 403 {
		t.Fatalf("stale bucket token = %d: %s", stale.Code, stale.Body.String())
	}
	if rr := call(http.MethodGet, base+"/storage/kv/namespaces/other/keys", nil); rr.Code != 400 {
		t.Fatalf("unregistered KV = %d", rr.Code)
	}
}

func TestCloudflareD1FileImportRetry(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.AdminToken = "admin-tok"
	h := s.AdminHandler()
	call := func(method, path string, body []byte, auth bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		if auth {
			req.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	base := "/client/v4/accounts/acme/d1/database"
	created := call(http.MethodPost, base, []byte(`{"name":"main"}`), true)
	if created.Code != 200 {
		t.Fatalf("create = %d: %s", created.Code, created.Body.String())
	}
	dbPath := base + "/" + createdD1UUID(t, created)
	sql := []byte("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('one');")
	digest := md5.Sum(sql)
	etag := hex.EncodeToString(digest[:])
	importPath := dbPath + "/import"
	initBody, _ := json.Marshal(map[string]string{"action": "init", "etag": etag})
	init := call(http.MethodPost, importPath, initBody, true)
	if init.Code != 200 {
		t.Fatalf("init = %d: %s", init.Code, init.Body.String())
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(init.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Filename  string `json:"filename"`
		UploadURL string `json:"upload_url"`
	}
	if err := json.Unmarshal(envelope["result"], &result); err != nil {
		t.Fatal(err)
	}
	if result.Filename == "" || result.UploadURL == "" {
		t.Fatalf("init result = %s", init.Body.String())
	}
	path := strings.TrimPrefix(result.UploadURL, "http://example.com")
	if rr := call(http.MethodPut, path, sql, false); rr.Code != 200 {
		t.Fatalf("upload = %d: %s", rr.Code, rr.Body.String())
	}
	ingestBody, _ := json.Marshal(map[string]string{"action": "ingest", "etag": etag, "filename": result.Filename})
	for range 2 {
		if rr := call(http.MethodPost, importPath, ingestBody, true); rr.Code != 200 {
			t.Fatalf("ingest = %d: %s", rr.Code, rr.Body.String())
		}
	}
	q := call(http.MethodPost, dbPath+"/query", []byte(`{"sql":"SELECT count(*) AS n FROM t"}`), true)
	if q.Code != 200 || !strings.Contains(q.Body.String(), `"n":1`) {
		t.Fatalf("import duplicate = %d: %s", q.Code, q.Body.String())
	}
}

func TestCloudflareD1ExportAndKVBulk(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.AdminToken = "admin-tok"
	h := s.AdminHandler()
	call := func(method, path string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	base := "/client/v4/accounts/acme"
	created := call(http.MethodPost, base+"/d1/database", []byte(`{"name":"main"}`))
	if created.Code != 200 {
		t.Fatalf("create D1: %s", created.Body.String())
	}
	dbPath := base + "/d1/database/" + createdD1UUID(t, created)
	if rr := call(http.MethodPost, base+"/storage/kv/namespaces", []byte(`{"title":"KV"}`)); rr.Code != 200 {
		t.Fatalf("create KV: %s", rr.Body.String())
	}
	if rr := call(http.MethodPost, dbPath+"/query", []byte(`{"sql":"CREATE TABLE witness(v TEXT); INSERT INTO witness VALUES ('exported');"}`)); rr.Code != 200 {
		t.Fatalf("seed D1: %s", rr.Body.String())
	}
	export := call(http.MethodPost, dbPath+"/export", []byte(`{"output_format":"polling","dump_options":{"tables":["witness"]}}`))
	if export.Code != 200 {
		t.Fatalf("export = %d %s", export.Code, export.Body.String())
	}
	var envelope struct {
		Result struct {
			Result struct {
				SignedURL string `json:"signed_url"`
			} `json:"result"`
		} `json:"result"`
	}
	if err := json.Unmarshal(export.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	path := strings.TrimPrefix(envelope.Result.Result.SignedURL, "http://example.com")
	if path == "" || path == envelope.Result.Result.SignedURL {
		t.Fatalf("export URL: %s", export.Body.String())
	}
	get := call(http.MethodGet, path, nil)
	if get.Code != 200 || !strings.Contains(get.Body.String(), "exported") || !strings.Contains(get.Body.String(), "CREATE TABLE witness") {
		t.Fatalf("download = %d %s", get.Code, get.Body.String())
	}
	kv, err := s.Control.GetResource(t.Context(), "acme", "kv", "KV")
	if err != nil {
		t.Fatal(err)
	}
	kvPath := base + "/storage/kv/namespaces/" + kv.ID
	bulkPath := kvPath + "/bulk"
	if rr := call(http.MethodPut, kvPath+"/values/short?expiration_ttl=59", []byte("v")); rr.Code != 400 {
		t.Fatalf("Cloudflare short TTL accepted: %d %s", rr.Code, rr.Body.String())
	}
	if rr := call(http.MethodPut, bulkPath, []byte(`[{"key":"short","value":"v","expiration_ttl":59}]`)); rr.Code != 400 {
		t.Fatalf("Cloudflare bulk short TTL accepted: %d %s", rr.Code, rr.Body.String())
	}
	put := call(http.MethodPut, bulkPath, []byte(`[{"key":"a","value":"one"},{"key":"b","value":"dHdv","base64":true}]`))
	if put.Code != 200 {
		t.Fatalf("bulk put = %d %s", put.Code, put.Body.String())
	}
	if got := call(http.MethodGet, kvPath+"/values/b", nil); got.Body.String() != "two" {
		t.Fatalf("bulk value = %s", got.Body.String())
	}
	del := call(http.MethodDelete, bulkPath, []byte(`["a","b"]`))
	if del.Code != 200 {
		t.Fatalf("bulk delete = %d %s", del.Code, del.Body.String())
	}
}

func TestCloudflareMultiSQL(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"SELECT ';' AS x;", false},
		{"SELECT 1; -- trailing ;", false},
		{"SELECT 1; SELECT 2;", true},
		{"CREATE TRIGGER audit AFTER INSERT ON t BEGIN SELECT 1; END;", false},
		{"CREATE TRIGGER audit AFTER INSERT ON t BEGIN SELECT 1; END; SELECT 2;", true},
		{"CREATE TABLE t(x); /* comment ; */ INSERT INTO t VALUES (1);", true},
	} {
		if got := cloudflareMultiSQL(tc.sql); got != tc.want {
			t.Errorf("%q = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestCloudflareWranglerMigrationSkipsChangedFile(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.AdminToken = "admin-tok"
	h := s.AdminHandler()
	call := func(sql string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]string{"sql": sql})
		req := httptest.NewRequest(http.MethodPost, "/client/v4/accounts/acme/d1/database/main/query", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "admin"))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	if _, err := s.Control.CreateResource(t.Context(), "acme", "d1", "main", "acme/__d1__/main", "ops"); err != nil {
		t.Fatal(err)
	}
	sql := "CREATE TABLE migrated(v TEXT);\nINSERT INTO \"d1_migrations\" (name) values ('0001_init.sql');"
	if rr := call(sql); rr.Code != 200 {
		t.Fatalf("apply = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(sql); rr.Code != 200 {
		t.Fatalf("retry = %d: %s", rr.Code, rr.Body.String())
	}
	changed := "CREATE TABLE migrated(v TEXT, extra TEXT);\nINSERT INTO \"d1_migrations\" (name) values ('0001_init.sql');"
	if rr := call(changed); rr.Code != 200 {
		t.Fatalf("changed migration = %d: %s", rr.Code, rr.Body.String())
	}
	custom := "CREATE TABLE other(v TEXT);\nINSERT INTO \"custom_migrations\" (name) values ('0001_init.sql');"
	if rr := call(custom); rr.Code != 200 {
		t.Fatalf("custom migration = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := call(custom); rr.Code != 200 {
		t.Fatalf("custom migration retry = %d: %s", rr.Code, rr.Body.String())
	}
	rows, err := s.D1.ListMigrationsTable(t.Context(), "acme", "main", "custom_migrations")
	if err != nil || len(rows) != 1 || rows[0].Name != "0001_init.sql" {
		t.Fatalf("custom migration state = %v, %v", rows, err)
	}
}

func TestCloudflareD1UUIDDeletionAndNameReuse(t *testing.T) {
	s := newScopeServer(t)
	const base = "/client/v4/accounts/acme/d1/database"
	adminToken := testRoleJWT(t, "admin")
	call := func(method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		rr := httptest.NewRecorder()
		s.AdminHandler().ServeHTTP(rr, req)
		if rr.Code != status {
			t.Fatalf("%s %s: %d want %d: %s", method, path, rr.Code, status, rr.Body.String())
		}
		return rr
	}
	create := func() string {
		t.Helper()
		rr := call(http.MethodPost, base, `{"name":"orders"}`, 200)
		var result struct {
			Result struct{ UUID, Name string }
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil || result.Result.Name != "orders" || result.Result.UUID == "" {
			t.Fatalf("bad create response: %s: %v", rr.Body.String(), err)
		}
		return result.Result.UUID
	}
	if _, err := s.Control.CreateResource(t.Context(), "acme", "d1", "orders", "acme/__d1__/orders", "test"); err != nil {
		t.Fatal(err)
	}
	oldPath := base + "/orders"
	call(http.MethodPost, oldPath+"/query", `{"sql":"CREATE TABLE old_data(v)"}`, 200)
	if id := create(); id != "orders" {
		t.Fatalf("retry moved legacy database to %q", id)
	}
	call(http.MethodGet, oldPath, "", 200)
	call(http.MethodDelete, oldPath, "", 200)
	newID := create()
	if len(newID) != 36 || newID[14] != '4' || create() != newID {
		t.Fatalf("bad new or retried UUID: %q", newID)
	}
	call(http.MethodGet, oldPath, "", 404)
	call(http.MethodDelete, oldPath, "", 404)
	if rr := call(http.MethodPost, base+"/"+newID+"/query", `{"sql":"SELECT name FROM sqlite_schema WHERE name='old_data'"}`, 200); strings.Contains(rr.Body.String(), `"name":"old_data"`) {
		t.Fatalf("new database reopened old data: %s", rr.Body.String())
	}
	if rr := call(http.MethodGet, base, "", 200); !strings.Contains(rr.Body.String(), newID) {
		t.Fatalf("list omitted UUID: %s", rr.Body.String())
	}
	d1BindingRejected := func(id string) bool {
		var meta cloudflareWorkerMetadata
		if err := decodeCloudflareMetadata([]byte(`{"bindings":[{"type":"d1","name":"DB","database_id":"`+id+`"}]}`), &meta); err != nil {
			t.Fatal(err)
		}
		result, _ := s.validateDeploy(t.Context(), deployReq{Namespace: "acme", Worker: "api", Bindings: meta.Bindings})
		for _, finding := range result.Errors {
			if finding.Code == "binding_unregistered" {
				return true
			}
		}
		return false
	}
	if !d1BindingRejected("orders") || d1BindingRejected(newID) {
		t.Fatal("deploy validation must reject the revoked ID and accept the active UUID")
	}
	for _, id := range []string{"orders", newID} {
		tok, err := testBindingJWT(s, scopedtoken.Claims{Namespace: "acme", Kind: "d1", Name: id})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/v1/d1/query?db="+id, strings.NewReader(`{"sql":"SELECT 1"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rr := httptest.NewRecorder()
		s.Handler().ServeHTTP(rr, req)
		want := 200
		if id == "orders" {
			want = 403
		}
		if rr.Code != want {
			t.Fatalf("binding JWT %s: %d want %d: %s", id, rr.Code, want, rr.Body.String())
		}
	}
}
