package userruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBoundDefaultWorkerEntrypoint(t *testing.T) {
	bin, err := FindWorkerd()
	if err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `import { WorkerEntrypoint, exports } from "cloudflare:workers";
class Base extends WorkerEntrypoint {
  async fetch() {
    const published = await exports.default.published();
    return new Response(published ? "published" : "draft");
  }
}
export default class extends Base {
  #name = "posts";
  published() {
    return this.env.DB.prepare("SELECT published").first("published");
  }
  scheduled(controller) {
    if (controller.cron !== "* * * * *" || controller.scheduledTime !== 123) throw Error("bad controller");
    controller.noRetry();
    this.ctx.waitUntil(exports.default.invalidate([this.#name]));
  }
  invalidate(tags) {
    if (tags[0] !== this.#name) throw Error("bad tags");
    this.ctx.waitUntil(new Promise(resolve => setTimeout(resolve, 150))
      .then(() => this.env.DB.prepare("UPDATE published").run()));
  }
};`
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "entrypoint.test", "worker": "blog"}},
		"workers": []any{map[string]any{
			"worker": "blog", "active": 1,
			"version": map[string]any{"number": 1, "bundle_sha": "shaBlog",
				"bindings": []any{map[string]string{"type": "d1", "name": "DB", "id": "DB"}}},
		}},
	}}}
	var published atomic.Bool
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			io.WriteString(w, tenant)
		case "/v1/internal/worker/bindings":
			json.NewEncoder(w).Encode(map[string]any{"bindings": map[string]any{
				"DB": map[string]any{"kind": "d1", "ns": "acme", "name": "DB",
					"authorization": map[string]any{"ns": "acme", "kind": "d1", "name": "DB", "worker": "blog", "version": 1, "resource": "acme/db"}},
			}})
		case "/v1/d1/query", "/v1/d1/exec":
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "UPDATE published") {
				published.Store(true)
			}
			fmt.Fprintf(w, `{"results":[{"columns":["published"],"rows":[[%t]]}]}`, published.Load())
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	path, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, bin, path) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime unavailable: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkFetch := func(want string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = "entrypoint.test"
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || string(body) != want {
			t.Errorf("fetch = %d %q, want 200 %q", resp.StatusCode, body, want)
		}
	}
	checkFetch("draft")
	req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/v1/timers/dispatch", internalPort),
		strings.NewReader(`{"namespace":"acme","worker":"blog","bundle_sha":"shaBlog","version":1,"cron":"* * * * *","scheduled_time_ms":123}`))
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result struct {
		OK      bool   `json:"ok"`
		NoRetry bool   `json:"no_retry"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !result.OK || !result.NoRetry {
		t.Errorf("scheduled = %d %+v", resp.StatusCode, result)
	}
	checkFetch("published")
}
