package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/d1"
	queuepkg "cellhive/internal/queue"
	"cellhive/internal/r2"
	"cellhive/internal/scopedtoken"
	"cellhive/internal/workflow"
)

// newDomainServer builds a control server with every data store wired so the
// per-domain resource + stats surface can be exercised end to end (ADR-157).
func newDomainServer(t *testing.T) *Server {
	t.Helper()
	s := newControlServer(t)
	cs := s.Store
	s.D1 = d1.New(cs)
	s.Queue = queuepkg.New(cs)
	s.configureQueueStore(s.Queue)
	s.Workflows = workflow.New(cs)
	s.R2 = r2.New(s.Bucket)
	return s
}

func statsBody(t *testing.T, rr *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return out
}

func TestResourceCreateScopeAssertion(t *testing.T) {
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	const scope = "acme/__kv__/imported"
	if _, err := s.Control.CreateResource(t.Context(), "acme", "kv", "orders", scope, "test"); err != nil {
		t.Fatal(err)
	}
	rr := mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources",
		`{"namespace":"acme","name":"orders","scope":"acme/__kv__/imported"}`)
	if got := statsBody(t, rr); got["id"] != "orders" || got["scope"] != scope {
		t.Fatalf("re-registration changed resource: %v", got)
	}
	for _, name := range []string{"orders", "new"} {
		rr := adminDo(t, admin, http.MethodPost, "/v1/kv/resources", "admin-tok",
			`{"namespace":"acme","name":"`+name+`","scope":"acme/__kv__/other"}`)
		if rr.Code != http.StatusBadRequest || statsBody(t, rr)["error"] != "invalid_resource_scope" {
			t.Fatalf("mismatched scope for %s = %d %s", name, rr.Code, rr.Body.String())
		}
	}
	rr = mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources",
		`{"namespace":"acme","name":"fresh","scope":"acme/__kv__/fresh"}`)
	if got := statsBody(t, rr); got["id"] == "fresh" || got["scope"] == "acme/__kv__/fresh" {
		t.Fatalf("old CLI default became physical scope: %v", got)
	}
}

func TestForceDeleteD1RejectsLegacyDOAlias(t *testing.T) {
	s := newDomainServer(t)
	ctx := t.Context()
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	const ref = "acme/__d1__/orders"
	if _, err := s.Control.CreateResource(ctx, "acme", "d1", "orders", ref, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Control.Deploy(ctx, "acme", "api", control.DeploySpec{
		BundleSHA: "deadbeef",
		Bindings:  []control.Binding{{Type: "d1", Name: "DB", ID: ref}},
	}, "test"); err != nil {
		t.Fatal(err)
	}
	tok, err := testBindingJWT(s, scopedtoken.Claims{Namespace: "acme", Kind: "d1", Name: "DB"})
	if err != nil {
		t.Fatal(err)
	}
	query := func() *httptest.ResponseRecorder {
		return do(t, s.Handler(), http.MethodPost, "/v1/d1/query?ns=acme&db=DB", tok, []byte(`{"sql":"SELECT 1"}`))
	}
	if rr := query(); rr.Code != http.StatusOK {
		t.Fatalf("legacy alias before revocation = %d %s", rr.Code, rr.Body.String())
	}
	mustAdmin(t, admin, http.MethodDelete, "/v1/d1/resources?namespace=acme&name=orders&force=1", "")
	if rr := query(); rr.Code != http.StatusForbidden || statsBody(t, rr)["error"] != "binding_not_registered" {
		t.Fatalf("legacy alias after revocation = %d %s", rr.Code, rr.Body.String())
	}
}

// TestPerKindResourceEndpoints covers the per-domain registry CRUD and its
// equivalence with the generic /v1/control/resource* aliases.
func TestPerKindResourceEndpoints(t *testing.T) {
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"other"}`)

	// Per-kind create defaults the scope server-side.
	rr := mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources", `{"namespace":"acme","name":"KV"}`)
	createdKV := statsBody(t, rr)
	if createdKV["scope"] != "acme/__kv__/"+createdKV["id"].(string) {
		t.Fatalf("kv create = %s", rr.Body.String())
	}
	// The generic list sees per-kind creates...
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/control/resources?namespace=acme&kind=kv", "")
	if !strings.Contains(rr.Body.String(), `"name":"KV"`) {
		t.Fatalf("generic list = %s", rr.Body.String())
	}
	// ...and the per-kind list sees generic creates.
	createdD1 := mustAdmin(t, admin, http.MethodPost, "/v1/control/resource", `{"namespace":"acme","kind":"d1","name":"DB"}`)
	dbID := statsBody(t, createdD1)["id"].(string)
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/d1/resources?namespace=acme", "")
	if !strings.Contains(rr.Body.String(), `"name":"DB"`) || !strings.Contains(rr.Body.String(), `"kind":"d1"`) {
		t.Fatalf("d1 list = %s", rr.Body.String())
	}
	// A body kind conflicting with the path is rejected.
	rr = adminDo(t, admin, http.MethodPost, "/v1/kv/resources", "admin-tok", `{"namespace":"acme","kind":"queue","name":"X"}`)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("kind mismatch = %d, want 400", rr.Code)
	}
	// Revoke: unknown -> 404, known -> 200, then the entry is gone.
	rr = adminDo(t, admin, http.MethodDelete, "/v1/kv/resources?namespace=acme&name=NOPE", "admin-tok", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("revoke unknown = %d, want 404", rr.Code)
	}
	rr = mustAdmin(t, admin, http.MethodDelete, "/v1/kv/resources?namespace=acme&name=KV", "")
	if !strings.Contains(rr.Body.String(), `"ok":true`) {
		t.Fatalf("revoke = %s", rr.Body.String())
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/kv/resources?namespace=acme", "")
	if strings.Contains(rr.Body.String(), `"name":"KV"`) {
		t.Fatalf("revoked resource still listed: %s", rr.Body.String())
	}
	// An in-use resource still requires force (ADR-156 semantics on the new path).
	b := mustAdmin(t, admin, http.MethodPost, "/v1/control/bundle", "export default {}")
	var bo struct {
		Sha string `json:"sha"`
	}
	_ = json.Unmarshal(b.Body.Bytes(), &bo)
	mustAdmin(t, admin, http.MethodPost, "/v1/control/deploy",
		`{"namespace":"acme","worker":"web","bundle_sha":"`+bo.Sha+`","bindings":[{"type":"d1","name":"DB","id":"`+dbID+`"}]}`)
	rr = adminDo(t, admin, http.MethodDelete, "/v1/d1/resources?namespace=acme&name=DB", "admin-tok", "")
	if rr.Code != http.StatusConflict || !strings.Contains(rr.Body.String(), `"referenced_by":["web"]`) {
		t.Fatalf("in-use revoke = %d %s", rr.Code, rr.Body.String())
	}
	rr = mustAdmin(t, admin, http.MethodDelete, "/v1/d1/resources?namespace=acme&name=DB&force=1", "")
	if !strings.Contains(rr.Body.String(), `"forced":true`) {
		t.Fatalf("forced revoke = %s", rr.Body.String())
	}
}

// TestPerKindStats covers each per-domain stats endpoint with real data.
func TestPerKindStats(t *testing.T) {
	ctx := context.Background()
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)

	// KV: page/file accounting, the expiry index, exact key counts.
	kvID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources", `{"namespace":"acme","name":"KV"}`))["id"].(string)
	claimSeededScope(t, s, cell.Scope{Namespace: "acme", Class: "__kv__", ID: kvID})
	kvCell, err := s.Store.Cell(ctx, cell.Scope{Namespace: "acme", Class: "__kv__", ID: kvID})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b"} {
		if err := kvCell.PutOpts(ctx, k, []byte("value"), nil, time.Now().Add(time.Hour).UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	rr := mustAdmin(t, admin, http.MethodGet, "/v1/kv/stats?namespace=acme&name="+kvID+"&exact=1", "")
	kv := statsBody(t, rr)["stats"].(map[string]any)
	if kv["expires_indexed"] != true {
		t.Fatalf("expires_indexed = %v", kv["expires_indexed"])
	}
	if kv["keys"] != float64(2) || kv["next_expiry_ms"] == float64(0) {
		t.Fatalf("kv stats = %v", kv)
	}
	if kv["size_bytes"] == float64(0) || kv["total_bytes"] == float64(0) {
		t.Fatalf("kv size stats = %v", kv)
	}

	// D1: table inventory (+ opt-in per-table dbstat).
	createdD1 := mustAdmin(t, admin, http.MethodPost, "/v1/d1/resources", `{"namespace":"acme","name":"DB"}`)
	dbID := statsBody(t, createdD1)["id"].(string)
	claimSeededScope(t, s, d1.Scope("acme", dbID))
	if _, err := s.D1.Exec(ctx, "acme", dbID, `CREATE TABLE users(id INTEGER PRIMARY KEY)`, nil); err != nil {
		t.Fatal(err)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/d1/stats?namespace=acme&name="+dbID, "")
	d1s := statsBody(t, rr)["stats"].(map[string]any)
	if d1s["tables"] != float64(1) || d1s["sqlite_version"] == "" {
		t.Fatalf("d1 stats = %v", d1s)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/d1/stats?namespace=acme&name="+dbID+"&tables=1", "")
	if body := rr.Body.String(); !strings.Contains(body, `"table_stats"`) || !strings.Contains(body, `"name":"users"`) {
		t.Fatalf("d1 table stats = %s", body)
	}

	// Queue: depth + lag fields via the per-domain path; the legacy flat
	// endpoint keeps working.
	queueID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/queue/resources", `{"namespace":"acme","name":"Q"}`))["id"].(string)
	claimSeededScope(t, s, cell.Scope{Namespace: "acme", Class: "__queue__", ID: queueID})
	if _, err := s.Queue.Send(ctx, "acme", queueID, []byte("m"), "text/plain", 0, ""); err != nil {
		t.Fatal(err)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/queue/stats?namespace=acme&name="+queueID, "")
	qs := statsBody(t, rr)["stats"].(map[string]any)
	if qs["depth"] != float64(1) || qs["visible"] != float64(1) {
		t.Fatalf("queue stats = %v", qs)
	}
	if _, ok := qs["oldest_visible_ms"]; !ok {
		t.Fatalf("queue stats missing lag fields: %v", qs)
	}
	if _, ok := qs["disk"]; !ok {
		t.Fatalf("queue stats missing disk: %v", qs)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/control/queue/status?namespace=acme&queue="+queueID, "")
	legacy := statsBody(t, rr)
	if legacy["depth"] != float64(1) {
		t.Fatalf("legacy queue status = %v", legacy)
	}
	if _, wrapped := legacy["stats"]; wrapped {
		t.Fatalf("legacy queue status must stay flat: %v", legacy)
	}

	// R2: tracked usage by default; diagnostic listing remains opt-in.
	bucketID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/r2/resources", `{"namespace":"acme","name":"BUCKET"}`))["id"].(string)
	if _, err := s.R2.Put(ctx, "acme", bucketID, "k1", []byte("12345")); err != nil {
		t.Fatal(err)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/r2/stats?namespace=acme&bucket="+bucketID, "")
	r2s := statsBody(t, rr)["stats"].(map[string]any)
	if r2s["objects"] != float64(1) || r2s["bytes"] != float64(5) || r2s["estimated"] != true || r2s["baseline"] != "from_first_tracked_write" {
		t.Fatalf("r2 stats = %v", r2s)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/r2/stats?namespace=acme&bucket="+bucketID+"&scan=1", "")
	r2s = statsBody(t, rr)["stats"].(map[string]any)
	if r2s["objects"] != float64(1) || r2s["bytes"] != float64(5) || r2s["truncated"] != false {
		t.Fatalf("r2 scan stats = %v", r2s)
	}

	// Workflow: exact instance breakdown on request.
	workflowID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/workflow/resources", `{"namespace":"acme","name":"WF"}`))["id"].(string)
	claimSeededScope(t, s, cell.Scope{Namespace: "acme", Class: "__workflow__", ID: workflowID})
	if _, err := s.Workflows.Create(ctx, "acme", workflowID, "", nil); err != nil {
		t.Fatal(err)
	}
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/workflow/stats?namespace=acme&name="+workflowID+"&exact=1", "")
	wfs := statsBody(t, rr)["stats"].(map[string]any)
	if wfs["instances"] != float64(1) {
		t.Fatalf("workflow stats = %v", wfs)
	}
	for _, tc := range []struct {
		kind, query, key string
		value            float64
	}{
		{"kv", "name=KV&exact=1", "keys", 2},
		{"d1", "name=DB", "tables", 1},
		{"queue", "name=Q", "depth", 1},
		{"r2", "bucket=BUCKET", "objects", 1},
		{"r2", "bucket=BUCKET&scan=1", "objects", 1},
		{"r2", "bucket=missing&resource_id=" + bucketID, "objects", 1},
		{"workflow", "name=WF&exact=1", "instances", 1},
	} {
		rr := mustAdmin(t, admin, http.MethodGet, "/v1/"+tc.kind+"/stats?namespace=acme&"+tc.query, "")
		if got := statsBody(t, rr)["stats"].(map[string]any)[tc.key]; got != tc.value {
			t.Errorf("%s %s: %s = %v, want %v", tc.kind, tc.query, tc.key, got, tc.value)
		}
	}

	// Hyperdrive: registration metadata only (never the origin URL).
	mustAdmin(t, admin, http.MethodPost, "/v1/hyperdrive/resources",
		`{"namespace":"acme","name":"HY","connection_string":"postgres://u:p@db:5432/app"}`)
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/hyperdrive/stats?namespace=acme&name=HY", "")
	if strings.Contains(rr.Body.String(), "postgres://") {
		t.Fatalf("hyperdrive stats leaked the origin URL: %s", rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), `"has_config":true`) {
		t.Fatalf("hyperdrive stats = %s", rr.Body.String())
	}

	// DO: the object index is off in this config, so stats must say so.
	rr = mustAdmin(t, admin, http.MethodGet, "/v1/do/stats?namespace=acme", "")
	if !strings.Contains(rr.Body.String(), `"available":false`) ||
		!strings.Contains(rr.Body.String(), "object_index_disabled") {
		t.Fatalf("do stats = %s", rr.Body.String())
	}
}

// TestStatsFailClosedAndScoped: stats 404 for revoked/unknown resources and 403
// for a namespace the caller has no grant on.
func TestStatsFailClosedAndScoped(t *testing.T) {
	ctx := context.Background()
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"other"}`)
	kvID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources", `{"namespace":"acme","name":"KV"}`))["id"].(string)
	claimSeededScope(t, s, cell.Scope{Namespace: "acme", Class: "__kv__", ID: kvID})
	mustAdmin(t, admin, http.MethodPost, "/v1/kv/resources", `{"namespace":"other","name":"FOREIGN"}`)

	// Unknown resource -> 404.
	rr := adminDo(t, admin, http.MethodGet, "/v1/kv/stats?namespace=acme&name=NOPE", "admin-tok", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("unknown stats = %d, want 404", rr.Code)
	}
	// Revoked resource -> 404 (tombstone).
	queueID := statsBody(t, mustAdmin(t, admin, http.MethodPost, "/v1/control/resource", `{"namespace":"acme","kind":"queue","name":"Q"}`))["id"].(string)
	mustAdmin(t, admin, http.MethodDelete, "/v1/queue/resources?namespace=acme&resource_id="+queueID, "")
	rr = adminDo(t, admin, http.MethodGet, "/v1/queue/stats?namespace=acme&name="+queueID, "admin-tok", "")
	if rr.Code != http.StatusNotFound {
		t.Fatalf("revoked stats = %d, want 404", rr.Code)
	}

	// A JWT scoped to acme cannot read another namespace's stats.
	token := testNamespaceJWT(t, s, "alice@corp", "acme")
	rr = adminTokenDo(t, s, http.MethodGet, "/v1/kv/stats?namespace=other&name=FOREIGN", token, "")
	if rr.Code != http.StatusForbidden {
		t.Fatalf("foreign ns stats = %d, want 403: %s", rr.Code, rr.Body.String())
	}
	_ = ctx
}

// TestMetricsBucketAndCellGauges: /metrics exposes the bucket op counters, the
// hot-path List counter and the owned/resident cell gauges (ADR-157 doc sync).
func TestMetricsBucketAndCellGauges(t *testing.T) {
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)

	rr := do(t, s.Handler(), http.MethodGet, "/metrics", testRoleJWT(t, "internal"), nil)
	body := rr.Body.String()
	for _, want := range []string{
		"cellhive_list_calls_total",
		"cellhive_bucket_ops_total{op=\"list\"}",
		"cellhive_resident_cells",
		"cellhive_cellstore_max_open_cells",
		"cellhive_cellstore_idle_ttl_seconds",
		"cellhive_restore_files_total",
		"cellhive_restore_max_image_bytes",
		"cellhive_go_heap_alloc_bytes",
		"cellhive_process_rss_bytes",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}

// TestMetricsPagedStats: /metrics exposes the paged-cell counters (ADR-160).
func TestMetricsPagedStats(t *testing.T) {
	s := newDomainServer(t)
	admin := s.AdminHandler()
	mustAdmin(t, admin, http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	rr := do(t, s.Handler(), http.MethodGet, "/metrics", testRoleJWT(t, "internal"), nil)
	body := rr.Body.String()
	for _, want := range []string{
		"cellhive_paged_cells",
		"cellhive_paged_faults_total",
		"cellhive_paged_runs_total",
		"cellhive_paged_prefetch_hits_total",
		"cellhive_paged_hydrated_pages",
		"cellhive_paged_total_pages",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}
}
