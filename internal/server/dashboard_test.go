package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/logbuf"
)

func TestDashboardWorkerList(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	for _, ns := range []string{"acme", "other"} {
		if _, err := s.Control.CreateApp(ctx, ns, "test"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Control.Deploy(ctx, ns, ns+"-staged", control.DeploySpec{BundleSHA: strings.Repeat("a", 64), StageOnly: true}, "test"); err != nil {
			t.Fatal(err)
		}
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	result := do(t, h, "GET", dashboardPath+"workers?namespace=acme", token, nil)
	if result.Code != 200 || !strings.Contains(result.Body.String(), `"name":"acme-staged"`) || strings.Contains(result.Body.String(), "other-staged") {
		t.Fatalf("worker list = %d %s", result.Code, result.Body)
	}
	if result := do(t, h, "GET", dashboardPath+"workers?namespace=other", token, nil); result.Code != http.StatusForbidden {
		t.Fatalf("foreign worker list = %d", result.Code)
	}
}

func TestDashboardDurableObjects(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/do/objects" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"objects":[
			{"namespace":"acme","worker":"acme-web","class":"Counter","storage_class":"Counter","shard":1,"id":"visible"},
			{"namespace":"acme","worker":"acme-web","class":"Counter","storage_class":"Counter","shard":1,"id":"also-visible"},
			{"namespace":"other","worker":"other-web","class":"Counter","shard":1,"id":"foreign-object"}]}`)
	}))
	defer runtime.Close()
	s.Cfg.DoRuntimes = []string{strings.TrimPrefix(runtime.URL, "http://"), runtime.URL}
	for _, ns := range []string{"acme", "other"} {
		if _, err := s.Control.CreateApp(ctx, ns, "test"); err != nil {
			t.Fatal(err)
		}
		spec := control.DeploySpec{BundleSHA: strings.Repeat("a", 64),
			Bindings: []control.Binding{{Name: "COUNTER", Type: "do", ID: "Counter"}, {Name: "ALIAS", Type: "do", ID: "Counter"}}}
		if _, err := s.Control.Deploy(ctx, ns, ns+"-web", spec, "test"); err != nil {
			t.Fatal(err)
		}
		spec.StageOnly = true
		spec.Bindings = []control.Binding{{Name: "STAGED", Type: "do", ID: "Staged"}}
		if _, err := s.Control.Deploy(ctx, ns, ns+"-web", spec, "test"); err != nil {
			t.Fatal(err)
		}
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	for _, endpoint := range []string{"classes", "objects"} {
		path := dashboardPath + "do/" + endpoint
		for query, status := range map[string]int{"": 403, "?namespace=other": 403, "?namespace=acme": 200} {
			if res := do(t, h, "GET", path+query, token, nil); res.Code != status {
				t.Fatalf("%s%s: %d %s", path, query, res.Code, res.Body)
			}
		}
	}
	res := do(t, h, "GET", dashboardPath+"do/classes?namespace=acme", token, nil)
	var classes struct{ Classes []control.DOClass }
	if err := json.Unmarshal(res.Body.Bytes(), &classes); err != nil || len(classes.Classes) != 1 ||
		classes.Classes[0] != (control.DOClass{Worker: "acme-web", Class: "Counter", StorageClass: "Counter"}) {
		t.Fatalf("active classes: %s (%v)", res.Body, err)
	}
	res = do(t, h, "GET", dashboardPath+"do/objects?namespace=acme", token, nil)
	var objects struct {
		Objects   []struct{ ID, Source string }
		Responded int `json:"runtimes_responded"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &objects); err != nil || len(objects.Objects) != 2 ||
		objects.Objects[0].ID != "visible" || objects.Objects[0].Source != "runtime" || objects.Responded != 2 {
		t.Fatalf("scoped objects: %s (%v)", res.Body, err)
	}
}

func TestDashboardR2DataRoutes(t *testing.T) {
	s := newScopeServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(t.Context(), "acme", "r2", "files", "", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	args := "?ns=acme&bucket=" + resource.ID
	object := dashboardPath + "r2/object" + args + "&key=example.txt"
	for _, step := range []struct {
		method, path, request, want string
		status                      int
	}{
		{"PUT", object, "sample", "", 200},
		{"GET", dashboardPath + "r2/list" + args, "", "example.txt", 200},
		{"GET", object, "", "sample", 200},
		{"GET", dashboardPath + "r2/list?ns=other&bucket=" + resource.ID, "", "", 403},
		{"DELETE", object, "", "", 200},
		{"GET", object, "", "", 404},
	} {
		result := do(t, h, step.method, step.path, token, []byte(step.request))
		if result.Code != step.status || !strings.Contains(result.Body.String(), step.want) {
			t.Fatalf("%s %s = %d %s, want %d %q", step.method, step.path, result.Code, result.Body, step.status, step.want)
		}
	}
}

func TestDashboardD1ImportExportAndMigrations(t *testing.T) {
	s := newScopeServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(t.Context(), "acme", "d1", "data", "", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	args := "?ns=acme&db=" + resource.ID
	sqlText := "CREATE TABLE imported (name TEXT); INSERT INTO imported VALUES ('example');"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(sqlText)))
	body, err := json.Marshal(map[string]string{"sql": sqlText, "digest": digest})
	if err != nil {
		t.Fatal(err)
	}
	h := s.AdminHandler()
	for _, step := range []struct {
		method, path, want string
		body               []byte
		status             int
	}{
		{"POST", dashboardPath + "d1/import" + args, `"applied":true`, body, 200},
		{"POST", dashboardPath + "d1/import" + args, `"applied":false`, body, 200},
		{"GET", dashboardPath + "d1/export" + args, "example", nil, 200},
		{"POST", dashboardPath + "d1/query" + args, `"columns":["other","name"]`, []byte(`{"sql":"SELECT 1 AS other, name FROM imported"}`), 200},
		{"POST", dashboardPath + "d1/migrations" + args, `"applied":true`, []byte(`{"name":"001_more.sql","sql":"CREATE TABLE more (id INTEGER);"}`), 200},
		{"GET", dashboardPath + "d1/migrations" + args, "001_more.sql", nil, 200},
		{"GET", dashboardPath + "d1/catalog" + args, `[0,"imported","table","name","TEXT"`, nil, 200},
		{"GET", dashboardPath + "d1/catalog" + args, `[1,"abs",null`, nil, 200},
		{"GET", dashboardPath + "d1/catalog?ns=other&db=" + resource.ID, "", nil, 403},
		{"GET", dashboardPath + "d1/export?ns=other&db=" + resource.ID, "", nil, 403},
	} {
		result := do(t, h, step.method, step.path, token, step.body)
		if result.Code != step.status || !strings.Contains(result.Body.String(), step.want) {
			t.Fatalf("%s %s = %d %s, want %d %q", step.method, step.path, result.Code, result.Body, step.status, step.want)
		}
	}
}

func TestDashboardVectorDataRoutes(t *testing.T) {
	s := newVectorizeServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(t.Context(), "acme", "vectorize", "vectors", "", []byte(`{"dimensions":2,"metric":"cosine"}`), "test")
	if err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	args := "?ns=acme&name=" + resource.ID
	h := s.AdminHandler()
	for _, step := range []struct {
		method, path, body, want string
		status                   int
	}{
		{"POST", dashboardPath + "vectorize/upsert" + args, `{"vectors":[{"id":"v1","values":[1,0]}]}`, "", 200},
		{"GET", dashboardPath + "vectorize/list" + args, "", "v1", 200},
		{"POST", dashboardPath + "vectorize/query" + args, `{"vector":[1,0],"topK":1}`, "v1", 200},
		{"POST", dashboardPath + "vectorize/delete" + args, `{"ids":["v1"]}`, "", 200},
		{"GET", dashboardPath + "vectorize/list?ns=other&name=" + resource.ID, "", "", 403},
	} {
		result := do(t, h, step.method, step.path, token, []byte(step.body))
		if result.Code != step.status || !strings.Contains(result.Body.String(), step.want) {
			t.Fatalf("%s %s = %d %s, want %d %q", step.method, step.path, result.Code, result.Body, step.status, step.want)
		}
	}
}

func TestDashboardKVListIncludesBoundedValuePreview(t *testing.T) {
	s := newScopeServer(t)
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(t.Context(), "acme", "kv", "data", "", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	base := "/client/v4/accounts/acme/storage/kv/namespaces/" + resource.ID
	for key, value := range map[string]string{"empty": "", "long": strings.Repeat("x", 4096), "short": "Hi"} {
		if resp := do(t, h, http.MethodPut, base+"/values/"+key, token, []byte(value)); resp.Code != 200 {
			t.Fatalf("put %s: %d %s", key, resp.Code, resp.Body)
		}
	}
	if res := do(t, h, http.MethodGet, base+"/keys", token, nil); res.Code != 200 || strings.Contains(res.Body.String(), "value_preview") {
		t.Fatalf("standard list: %d %s", res.Code, res.Body)
	}
	res := do(t, h, http.MethodGet, dashboardPath+"kv/keys?ns=acme&name="+resource.ID, token, nil)
	var response struct {
		Result []struct {
			Name      string `json:"name"`
			Data      []byte `json:"value_preview"`
			Truncated bool   `json:"value_truncated"`
		} `json:"result"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &response); res.Code != 200 || err != nil || len(response.Result) != 3 {
		t.Fatalf("preview list: %d %s (%v)", res.Code, res.Body, err)
	}
	got := response.Result
	if got[0].Name != "empty" || len(got[0].Data) != 0 || got[0].Truncated ||
		got[1].Name != "long" || len(got[1].Data) != 256 || !got[1].Truncated ||
		got[2].Name != "short" || string(got[2].Data) != "Hi" || got[2].Truncated {
		t.Fatalf("unexpected previews: %+v", got)
	}
}

func TestDashboardKVConditionalEdit(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(ctx, "acme", "kv", "data", "", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	scope, err := cell.ParseScope(resource.Scope)
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	expiry := time.Now().Add(time.Hour).Truncate(time.Second).UnixMilli() + 731
	const metadata = `{ "id": 9223372036854775807 }`
	if err := c.PutOpts(ctx, "key", []byte("old"), []byte(metadata), expiry); err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	path := dashboardPath + "kv/edit?ns=acme&name=" + resource.ID + "&key=key"
	getRevision := func() string {
		t.Helper()
		res := do(t, h, http.MethodGet, path, token, nil)
		var snapshot struct {
			Revision string `json:"revision"`
		}
		if err := json.Unmarshal(res.Body.Bytes(), &snapshot); res.Code != 200 || err != nil || snapshot.Revision == "" {
			t.Fatalf("snapshot: %d %s (%v)", res.Code, res.Body, err)
		}
		return snapshot.Revision
	}
	update := func(revision, fields string, want int) {
		t.Helper()
		res := do(t, h, http.MethodPatch, path, token, []byte(`{"revision":"`+revision+`",`+fields+`}`))
		if res.Code != want {
			t.Fatalf("edit: %d %s, want %d", res.Code, res.Body, want)
		}
	}
	revision := getRevision()
	update(revision, `"value":"new"`, 200)
	update(revision, `"value":"stale"`, 409)
	// Read SQLite using an independent connection instead of the edit handler.
	reader, err := cellstore.Open(c.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	assertRow := func(wantValue, wantMetadata string, wantExpiry int64) {
		t.Helper()
		var value, meta []byte
		var expires int64
		if err := reader.QueryRow(`SELECT value,meta,expires_ms FROM _cf_kv WHERE key='key'`).Scan(&value, &meta, &expires); err != nil ||
			string(value) != wantValue || string(meta) != wantMetadata || expires != wantExpiry {
			t.Fatalf("readback = %q %q %d (%v)", value, meta, expires, err)
		}
	}
	assertRow("new", metadata, expiry)
	update(getRevision(), `"metadata":"","ttl_seconds":0`, 200)
	assertRow("new", "", 0)
	// Two clients race with the same revision. Both use the real write route.
	revision = getRevision()
	start := make(chan struct{})
	codes := make(chan int, 2)
	for _, value := range []string{"concurrent-a", "concurrent-b"} {
		go func(value string) {
			<-start
			data, _ := json.Marshal(map[string]string{"revision": revision, "value": value})
			req := httptest.NewRequest(http.MethodPatch, path, bytes.NewReader(data))
			req.Header.Set("Authorization", "Bearer "+token)
			result := httptest.NewRecorder()
			h.ServeHTTP(result, req)
			codes <- result.Code
		}(value)
	}
	close(start)
	first, second := <-codes, <-codes
	if min(first, second) != 200 || max(first, second) != 409 {
		t.Fatalf("concurrent edits: %d, %d", first, second)
	}
	got, _, err := c.Get(ctx, "key")
	if err != nil || (string(got) != "concurrent-a" && string(got) != "concurrent-b") {
		t.Fatalf("concurrent readback: %s (%v)", got, err)
	}
	revision = getRevision()
	if err := c.PutOpts(ctx, "key", []byte("expired"), []byte(metadata), time.Now().Add(-time.Second).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	update(revision, `"value":"resurrected","ttl_seconds":0`, 409)
	if _, _, err := c.Get(ctx, "key"); !errors.Is(err, cellstore.ErrNotFound) {
		t.Fatalf("expired key became readable: %v", err)
	}
}

func TestDashboardDiscoveryIndexDegraded(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	s.Cfg.DOObjectIndex = true
	objects := s.supervisorBlobs()
	if objects == nil {
		t.Fatal("test bucket unavailable")
	}
	for name, content := range map[string]string{
		"valid":   `{"namespace":"acme","worker":"web","class":"Counter","shard":1,"name":"valid"}`,
		"invalid": `{"namespace":"acme","worker":"web","class":"Counter","shard":1,"name":"different"}`,
	} {
		if _, err := objects.Put(ctx, doObjectIndexKey("acme", "web", "Counter", 1, name), []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	path := dashboardPath + "do/objects?namespace=acme"
	check := func(status, content string) {
		t.Helper()
		res := do(t, s.AdminHandler(), "GET", path, token, nil)
		if res.Code != 200 || !strings.Contains(res.Body.String(), `"index_status":"`+status+`"`) ||
			!strings.Contains(res.Body.String(), content) || strings.Contains(res.Body.String(), "different") {
			t.Fatalf("index %s: %d %s", status, res.Code, res.Body)
		}
	}
	check("partial", `"name":"valid"`)
	s.Bucket = nil
	check("unavailable", `"objects":[]`)
}

func TestDashboardHistoryAndResourceCursors(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	for i := range 52 {
		if _, err := s.Control.CreateCellResourceWithScope(ctx, "acme", "d1", fmt.Sprintf("db-%03d", i), "", nil, "test"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Control.Deploy(ctx, "acme", "web", control.DeploySpec{BundleSHA: fmt.Sprintf("%064x", i+1), StageOnly: true}, "test"); err != nil {
			t.Fatal(err)
		}
	}
	s.Logs = logbuf.New(150, 5)
	for i := range 175 {
		s.Logs.Add(logbuf.Entry{Namespace: "acme", Worker: "web", Message: fmt.Sprint(i)})
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	get := func(path string, destination any) {
		t.Helper()
		res := do(t, h, http.MethodGet, path, token, nil)
		if err := json.Unmarshal(res.Body.Bytes(), destination); res.Code != 200 || err != nil {
			t.Fatalf("%s: %d %s (%v)", path, res.Code, res.Body, err)
		}
	}
	var resources struct {
		Resources []control.ResourceRef
		Next      string
	}
	base := dashboardPath + "resources/d1?namespace=acme"
	get(base, &resources)
	if len(resources.Resources) != 50 || resources.Next != "db-049" {
		t.Fatalf("resource page size=%d next=%q", len(resources.Resources), resources.Next)
	}
	after := resources.Next
	if _, err := s.Control.CreateCellResourceWithScope(ctx, "acme", "d1", "aaa-added", "", nil, "test"); err != nil {
		t.Fatal(err)
	}
	get(base+"&after="+after, &resources)
	if len(resources.Resources) != 2 || resources.Resources[0].Name != "db-050" || resources.Next != "" {
		t.Fatalf("resource continuation: %+v", resources)
	}
	get(base+"&detail="+resources.Resources[1].ID, &resources)
	if len(resources.Resources) != 1 || resources.Resources[0].Name != "db-051" {
		t.Fatalf("resource deep link: %+v", resources)
	}

	var versions struct {
		Releases []control.Release
		Next     string
	}
	base = dashboardPath + "releases?namespace=acme&worker=web"
	get(base, &versions)
	if len(versions.Releases) != 50 || versions.Releases[0].Version != 52 || versions.Next != "3" {
		t.Fatalf("version page size=%d next=%q", len(versions.Releases), versions.Next)
	}
	get(base+"&before="+versions.Next, &versions)
	if len(versions.Releases) != 2 || versions.Releases[0].Version != 2 || versions.Next != "" {
		t.Fatalf("version continuation: %+v", versions)
	}

	var logs struct {
		Entries []logbuf.Entry
		Next    string
	}
	base = dashboardPath + "logs?namespace=acme&worker=web"
	get(base, &logs)
	if len(logs.Entries) != 100 || logs.Entries[0].Message != "75" || logs.Next == "" {
		t.Fatalf("log page size=%d next=%q", len(logs.Entries), logs.Next)
	}
	next := logs.Next
	get(base+"&before="+next, &logs)
	if len(logs.Entries) != 50 || logs.Entries[0].Message != "25" || logs.Entries[49].Message != "74" || logs.Next != "" {
		t.Fatalf("log continuation size=%d next=%q", len(logs.Entries), logs.Next)
	}
	s.Logs = logbuf.New(150, 5)
	if res := do(t, h, http.MethodGet, base+"&before="+next, token, nil); res.Code != 409 {
		t.Fatalf("cursor accepted across buffers: %d %s", res.Code, res.Body)
	}
}
