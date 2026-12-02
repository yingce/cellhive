package userruntime

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cellhive/internal/bearertoken"

	collectorlog "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"
)

func testJWTKey(role string) string {
	key, err := bearertoken.DeriveKey(bytes.Repeat([]byte{0x71}, 32), "token/"+role)
	if err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(key)
}

func testJWTAuthorization(role string) string {
	token, err := bearertoken.MintInternal(testJWTKey(role), role, "runtime-test", time.Now())
	if err != nil {
		panic(err)
	}
	return "Bearer " + token
}

func verifyTestJWTAuthorization(authorization, role string) error {
	return bearertoken.VerifyInternal(http.Header{"Authorization": {authorization}}, testJWTKey(role), role, time.Now())
}

func verifyTestBindingJWT(authorization string) (bearertoken.Claims, error) {
	token, err := bearertoken.Bearer(http.Header{"Authorization": {authorization}})
	if err != nil {
		return bearertoken.Claims{}, err
	}
	key, err := bearertoken.DecodeKey(testJWTKey("scope"))
	if err != nil {
		return bearertoken.Claims{}, err
	}
	kid, claims, err := bearertoken.Verify(key, token, time.Now())
	if err == nil && (kid != "token/scope" || claims.Type != "binding") {
		err = fmt.Errorf("unexpected binding kid/type: %s/%s", kid, claims.Type)
	}
	return claims, err
}

func testDOTicket() string {
	key, err := bearertoken.DecodeKey(testJWTKey("do-ticket"))
	if err != nil {
		panic(err)
	}
	now, shard := time.Now().Unix(), 0
	token, err := bearertoken.Mint(key, "token/do-ticket", bearertoken.Claims{Ver: 1, Type: "internal", Subject: "do-test", Audience: "cellhive", IssuedAt: now, ExpiresAt: now + 30, Namespace: "acme", Worker: "web", StorageClass: "Room", Shard: &shard, Execution: `{"class":"Room","bundle_sha":"sha","storage_id":"","version":0,"limits":null}`})
	if err != nil {
		panic(err)
	}
	return token
}

func verifyTestDOTicket(authorization string) error {
	token, err := bearertoken.Bearer(http.Header{"Authorization": {authorization}})
	if err != nil {
		return err
	}
	key, err := bearertoken.DecodeKey(testJWTKey("do-ticket"))
	if err != nil {
		return err
	}
	kid, c, err := bearertoken.Verify(key, token, time.Now())
	if err == nil && (kid != "token/do-ticket" || c.Namespace != "acme" || c.Worker != "web" || c.StorageClass != "Room" || c.Shard == nil || *c.Shard != 0) {
		return fmt.Errorf("unexpected DO ticket: %s %+v", kid, c)
	}
	return err
}

// tenantBundle is a tenant module with a queue() handler that echoes the batch.
const tenantBundle = `
export default {
  async fetch() { return new Response("tenant"); },
  async queue(batch, env, ctx) {
    if (batch[0].body === "alpha" || batch[0].body === "beta") {
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    if (batch[0].contentType === "v8") {
      const v = batch[0].body;
      return "v8:" + typeof v.n + ":" + v.n + ":" + v.when.toISOString() + ":" + [...v.bytes].join(",");
    }
    return "handled:" + batch.length + ":" + batch[0].body;
  },
};
`

func TestDynamicWorkerCodeContainsNoPlatformCredential(t *testing.T) {
	for _, path := range []string{
		"../../workerd/user-runtime/loader.js",
		"../../workerd/user-runtime/internal.js",
	} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		s := string(b)
		for _, leaked := range []string{
			`cellUrl: ${JSON.stringify(env.CELL_URL`,
			`cellToken: ${JSON.stringify(env.CELL_TOKEN`,
		} {
			if strings.Contains(s, leaked) {
				t.Errorf("%s renders a platform credential into final WorkerCode: %s", path, leaked)
			}
		}
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func noProxyClient() *http.Client {
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{Proxy: nil},
		// Assertions check redirects themselves, so do not follow them.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// TestUserRuntimeFetchesBundleThroughPresignedURL proves the runtime uses the
// cell-agent only to mint a short-lived URL; bundle bytes come from the signed
// target and never traverse the internal streaming endpoint.
func TestUserRuntimeFetchesBundleThroughPresignedURL(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	var signedHits, internalHits atomic.Int32
	var agent *httptest.Server
	agent = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/internal/bundle-url":
			_ = json.NewEncoder(w).Encode(map[string]any{"url": agent.URL + "/signed/bundle"})
		case "/signed/bundle":
			signedHits.Add(1)
			_, _ = w.Write([]byte(tenantBundle))
		case "/v1/internal/bundle":
			internalHits.Add(1)
			http.Error(w, "streaming endpoint must not be used", http.StatusTeapot)
		default:
			http.NotFound(w, r)
		}
	}))
	defer agent.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: agent.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("user-runtime did not become healthy: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	body, _ := json.Marshal(map[string]any{
		"namespace": "demo", "worker": "consumer", "bundle_sha": "sha1", "queue": "jobs",
		"messages": []map[string]any{{"id": "m1", "body": base64.StdEncoding.EncodeToString([]byte("hello")), "content_type": "text/plain", "attempts": 1}},
	})
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/queues/dispatch", bytes.NewReader(body))
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	req.Header.Set("content-type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("dispatch = %d: %s", resp.StatusCode, b)
	}
	if signedHits.Load() != 1 || internalHits.Load() != 0 {
		t.Fatalf("artifact reads signed=%d internal=%d, want 1/0", signedHits.Load(), internalHits.Load())
	}
}

// TestUserRuntimeDispatchesQueueToTenantHandler is an end-to-end test against a
// real pinned workerd: a queue dispatch is loaded via workerLoader and delivered
// to the tenant's queue() handler.
func TestUserRuntimeDispatchesQueueToTenantHandler(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}

	// Stub cell-agent artifact endpoint serving the tenant bundle.
	var gotToken string
	var tailEvents []map[string]any
	var tailSince uint64
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/internal/worker/bindings" {
			_, _ = w.Write([]byte(`{"bindings":{},"vars":{}}`))
			return
		}
		if r.URL.Path == "/v1/internal/logs" {
			http.Error(w, "unexpected Tail push", http.StatusInternalServerError)
			return
		}
		if r.URL.Path != "/v1/internal/bundle" {
			http.NotFound(w, r)
			return
		}
		gotToken = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(tenantBundle))
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	dir := t.TempDir()
	capnpPath, err := Render(dir, Config{
		CellURL:           stub.URL,
		CellToken:         testJWTKey("internal"),
		DispatchToken:     testJWTKey("dispatch"),
		LogToken:          testJWTKey("log"),
		BindingSigningKey: testJWTKey("scope"),
		InternalPort:      internalPort,
		PublicPort:        publicPort,
		PlatformJS:        "../../workerd/user-runtime",
		FacadesJS:         "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	collectTail := func() error {
		req, _ := http.NewRequest(http.MethodGet, base+"/v1/internal/logs/events?ns=demo&worker=consumer&since="+strconv.FormatUint(tailSince, 10), nil)
		req.Header.Set("Authorization", testJWTAuthorization("log"))
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("Tail query status %d", resp.StatusCode)
		}
		var page struct {
			Events []struct {
				Seq   uint64         `json:"seq"`
				Event map[string]any `json:"event"`
			} `json:"events"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
			return err
		}
		for _, item := range page.Events {
			tailSince = item.Seq
			tailEvents = append(tailEvents, item.Event)
		}
		return nil
	}
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("user-runtime did not become healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	payload := map[string]any{
		"namespace":  "demo",
		"worker":     "consumer",
		"bundle_sha": "sha1",
		"queue":      "jobs",
		"messages": []map[string]any{{
			"id":           "m1",
			"body":         base64.StdEncoding.EncodeToString([]byte("hello")),
			"content_type": "text/plain",
			"attempts":     1,
		}},
	}
	body, _ := json.Marshal(payload)

	// Unauthorized (no dispatch token) -> 401.
	unauth, err := client.Post(base+"/v1/queues/dispatch", "application/json", bytes.NewReader(body))
	if err != nil {
		cancel()
		t.Fatalf("unauth dispatch: %v", err)
	}
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no-token dispatch = %d, want 401", unauth.StatusCode)
	}

	// Authorized -> handler runs.
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/queues/dispatch", bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("dispatch: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		OK      bool   `json:"ok"`
		Handled int    `json:"handled"`
		Result  string `json:"result"`
		Error   string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !out.OK {
		t.Fatalf("dispatch status=%d out=%+v", resp.StatusCode, out)
	}
	if out.Handled != 1 || out.Result != "handled:1:hello" {
		t.Fatalf("handler result = %+v; want handled:1:hello", out)
	}
	if verifyTestJWTAuthorization(gotToken, "internal") != nil {
		t.Fatalf("bundle fetch token = %q", gotToken)
	}

	v8Payload := map[string]any{
		"namespace": "demo", "worker": "consumer", "bundle_sha": "sha1", "queue": "jobs",
		"messages": []map[string]any{{
			"id": "m2", "content_type": "v8", "attempts": 1,
			"body": base64.StdEncoding.EncodeToString([]byte(`{"__cellhive_v8":{"t":"o","i":0,"v":{"n":{"t":"bigint","v":"9"},"when":{"t":"Date","i":1,"v":1792022400000},"bytes":{"t":"TypedArray","i":2,"c":"Uint8Array","b":"AID/"}}}}`)),
		}},
	}
	v8Body, _ := json.Marshal(v8Payload)
	v8Req, _ := http.NewRequest(http.MethodPost, base+"/v1/queues/dispatch", bytes.NewReader(v8Body))
	v8Req.Header.Set("content-type", "application/json")
	v8Req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	v8Resp, err := client.Do(v8Req)
	if err != nil {
		t.Fatalf("v8 dispatch: %v", err)
	}
	defer v8Resp.Body.Close()
	var v8Out struct {
		OK     bool   `json:"ok"`
		Result string `json:"result"`
		Error  string `json:"error"`
	}
	if err := json.NewDecoder(v8Resp.Body).Decode(&v8Out); err != nil {
		t.Fatal(err)
	}
	if v8Resp.StatusCode != http.StatusOK || !v8Out.OK || v8Out.Result != "v8:bigint:9:2026-10-15T00:00:00.000Z:0,128,255" {
		t.Fatalf("v8 dispatch status=%d out=%+v", v8Resp.StatusCode, v8Out)
	}

	// Overlapping RPCs must each carry their own trusted Queue metadata in
	// their native Tail trace, including when the handler emits no console line.
	var dispatchErrs = make(chan error, 2)
	for _, name := range []string{"alpha", "beta"} {
		name := name
		go func() {
			copyPayload := map[string]any{
				"namespace": "demo", "worker": "consumer", "bundle_sha": "sha1", "queue": name,
				"messages": []map[string]any{{"id": name, "body": base64.StdEncoding.EncodeToString([]byte(name)), "content_type": "text/plain", "attempts": 1}},
			}
			encoded, _ := json.Marshal(copyPayload)
			request, _ := http.NewRequest(http.MethodPost, base+"/v1/queues/dispatch", bytes.NewReader(encoded))
			request.Header.Set("content-type", "application/json")
			request.Header.Set("Authorization", testJWTAuthorization("dispatch"))
			response, err := client.Do(request)
			if err != nil {
				dispatchErrs <- err
				return
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				dispatchErrs <- fmt.Errorf("%s dispatch status %d", name, response.StatusCode)
				return
			}
			dispatchErrs <- nil
		}()
	}
	for range 2 {
		if err := <-dispatchErrs; err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	var badPayload any
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if err := collectTail(); err != nil {
			t.Fatal(err)
		}
		for _, event := range tailEvents {
			if event["event_type"] != "queue" {
				continue
			}
			info, _ := event["event"].(map[string]any)
			name, _ := info["queue"].(string)
			if name == "alpha" || name == "beta" {
				if info["batchSize"] != float64(1) || info["rpcMethod"] != "handleQueue" {
					badPayload = info
				}
				seen[name] = true
			}
		}
		if badPayload != nil {
			t.Fatalf("Queue Tail payload = %#v", badPayload)
		}
		if seen["alpha"] && seen["beta"] {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !seen["alpha"] || !seen["beta"] {
		t.Fatalf("concurrent Queue Tail payloads missing: %#v", seen)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestRuntimeRejectsUserEnvOverBudget catches a bypass of the control-plane
// preflight: a directly supplied oversized vars map must fail in the trusted
// host before workerLoader creates a tenant isolate.
func TestRuntimeRejectsUserEnvOverBudget(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/internal/bundle" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(tenantBundle))
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL:           stub.URL,
		CellToken:         testJWTKey("internal"),
		DispatchToken:     testJWTKey("dispatch"),
		BindingSigningKey: testJWTKey("scope"),
		InternalPort:      internalPort,
		PublicPort:        publicPort,
		PlatformJS:        "../../workerd/user-runtime",
		FacadesJS:         "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, getErr := client.Get(base + "/healthz")
		if getErr == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("user-runtime did not become healthy: %v", getErr)
		}
		time.Sleep(200 * time.Millisecond)
	}

	payload := map[string]any{
		"namespace":  "demo",
		"worker":     "consumer",
		"bundle_sha": "sha1",
		"queue":      "jobs",
		"bindings":   map[string]any{},
		"vars":       map[string]any{"huge": strings.Repeat("x", 1016*1024)},
		"messages":   []any{},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, base+"/v1/queues/dispatch", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	defer resp.Body.Close()
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError || got["error"] != "worker_env_too_large" {
		t.Fatalf("oversized dispatch = %d %#v, want 500 worker_env_too_large", resp.StatusCode, got)
	}
	if got["max_bytes"] != float64(1040384) {
		t.Fatalf("max_bytes = %#v, want 1040384", got["max_bytes"])
	}
	if actual, ok := got["actual_bytes"].(float64); !ok || actual <= 1040384 {
		t.Fatalf("actual_bytes = %#v, want > 1040384", got["actual_bytes"])
	}
	if len(got) != 3 {
		t.Fatalf("budget response leaked extra fields: %#v", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestRenderSubstitutesConfig checks host secrets are environment-backed while
// non-secret structural settings remain rendered (no workerd required).
func TestRenderSubstitutesConfig(t *testing.T) {
	dir := t.TempDir()
	path, err := Render(dir, Config{
		LogCaptureURLs: []string{"http://tail-host.invalid"},
		CellURL:        "http://cell:7001", CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: 18088, PublicPort: 18081,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	for _, leaked := range []string{"http://tail-host.invalid", "http://cell:7001", testJWTKey("internal"), testJWTKey("scope")} {
		if strings.Contains(string(data), leaked) {
			t.Fatalf("capnp leaks %q:\n%s", leaked, data)
		}
	}
	for _, want := range []string{
		`(name = "LOG_CAPTURE_URLS", fromEnvironment = "CELLHIVE_HOST_LOG_CAPTURE_URLS")`,
		`(name = "CELL_URL", fromEnvironment = "CELLHIVE_HOST_CELL_URL")`,
		`(name = "CELL_TOKEN", fromEnvironment = "CELLHIVE_HOST_CELL_TOKEN")`,
		":18088", ":18081", `embed "internal.js"`, `embed "budget.js"`,
	} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("capnp missing %q:\n%s", want, data)
		}
	}
	if copied, err := os.ReadFile(filepath.Join(dir, "budget.js")); err != nil {
		t.Fatalf("read copied budget module: %v", err)
	} else if source, err := os.ReadFile("../../workerd/platform/budget.js"); err != nil || !bytes.Equal(copied, source) {
		t.Fatalf("copied budget module differs from platform source: %v", err)
	}
}

func TestRenderDisablesTenantLogCapture(t *testing.T) {
	path, err := Render(t.TempDir(), Config{
		CellURL: "http://cell:7001", CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: 18088, PublicPort: 18081,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js", DisableTenantLogs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(data), `(name = "CH_LOG_CAPTURE", text = "0")`); got != 2 {
		t.Fatalf("disabled capture bindings = %d, want 2", got)
	}
}

func TestFromEnvironmentRequiresExplicitChildEnv(t *testing.T) {
	workerd, err := FindWorkerd()
	if err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	internalPort, publicPort := freePort(t), freePort(t)
	cfg := Config{
		CellURL: "http://127.0.0.1:1", CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	}
	path, err := Render(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Even if the parent has a matching variable, an explicitly empty child
	// environment must not inherit it.
	t.Setenv("CELLHIVE_HOST_CELL_URL", cfg.CellURL)
	missingCtx, missingCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer missingCancel()
	started := time.Now()
	if err := Run(missingCtx, workerd, path, []string{}); err == nil {
		t.Fatal("workerd unexpectedly started without required host environment")
	} else if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("missing host environment was not rejected at startup (elapsed %s): %v", elapsed, err)
	}

	childEnv, err := WorkerdEnv(cfg)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(runCtx, workerd, path, childEnv) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, getErr := noProxyClient().Get(base + "/healthz")
		if getErr == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("workerd did not start with explicit host environment: %v", getErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const webTenantBundle = `
import { WorkerEntrypoint } from "cloudflare:workers";
export default class extends WorkerEntrypoint {
  async fetch(req) {
    const url = new URL(req.url);
    return Response.json({
      greeting: this.env.GREETING,
      path: url.pathname,
      internalHeader: req.headers.get("x-cellhive-internal-token"),
      scopeHeader: req.headers.get("x-cellhive-scope-token"),
      ordinaryHeader: req.headers.get("x-client-header"),
      traceparent: req.headers.get("traceparent"),
    });
  }
}
`

// TestUserRuntimePublicLoaderRoutesAndLoads is an end-to-end test against real
// workerd: the public loader pulls the routing projection, matches the Host,
// resolves the active version, loads the bundle and runs the tenant fetch
// handler with vars, stripping platform headers.
func TestUserRuntimePublicLoaderRoutesAndLoads(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}

	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{
			"worker":  "web",
			"active":  1,
			"version": map[string]any{"number": 1, "bundle_sha": "shaWeb", "vars": map[string]string{"GREETING": "hi"}},
		}},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(webTenantBundle))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	dir := t.TempDir()
	capnpPath, err := Render(dir, Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("public loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	req, _ := http.NewRequest(http.MethodGet, public+"/x", nil)
	req.Host = "app.test"
	req.Header.Set("x-cellhive-internal-token", "should-be-stripped")
	req.Header.Set("x-cellhive-scope-token", "also-stripped")
	req.Header.Set("x-client-header", "preserved")
	const givenTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req.Header.Set("traceparent", givenTrace)
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out struct {
		Greeting       string `json:"greeting"`
		Path           string `json:"path"`
		InternalHeader any    `json:"internalHeader"`
		ScopeHeader    any    `json:"scopeHeader"`
		OrdinaryHeader string `json:"ordinaryHeader"`
		Traceparent    string `json:"traceparent"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Greeting != "hi" || out.Path != "/x" {
		t.Fatalf("tenant response = %+v", out)
	}
	if out.InternalHeader != nil || out.ScopeHeader != nil {
		t.Fatalf("platform headers leaked to tenant: internal=%v scope=%v", out.InternalHeader, out.ScopeHeader)
	}
	if out.OrdinaryHeader != "preserved" || out.Traceparent != givenTrace {
		t.Fatalf("ordinary/trace headers changed: ordinary=%q traceparent=%q", out.OrdinaryHeader, out.Traceparent)
	}

	// Unknown host -> 404.
	bad, _ := http.NewRequest(http.MethodGet, public+"/", nil)
	bad.Host = "nope.test"
	bresp, err := client.Do(bad)
	if err != nil {
		t.Fatalf("bad request: %v", err)
	}
	bresp.Body.Close()
	if bresp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown host status = %d, want 404", bresp.StatusCode)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// A retired version must keep an already returned response body alive even
// after the public loader has released its fetch RPC reference.
func TestUserRuntimeStreamSurvivesVersionRetirement(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	var active atomic.Int32
	active.Store(1)
	projection := func() map[string]any {
		v := int(active.Load())
		return map[string]any{"apps": []any{map[string]any{
			"namespace": "acme",
			"routes":    []any{map[string]any{"host": "stream.test", "worker": "web"}},
			"workers": []any{map[string]any{"worker": "web", "active": v,
				"version": map[string]any{"number": v, "bundle_sha": fmt.Sprintf("stream-v%d", v)}}},
		}}}
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(projection(), w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "stream-v1" {
				_, _ = w.Write([]byte(`export default {fetch() { return new Response(new ReadableStream({start(c) { c.enqueue(new TextEncoder().encode("first|")); setTimeout(() => { c.enqueue(new TextEncoder().encode("last")); c.close(); }, 6000); }}), {headers: {"x-version": "v1"}}); }};`))
			} else {
				_, _ = w.Write([]byte(`export default {fetch() { return new Response("version-2", {headers: {"x-version": "v2"}}); }};`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		HostCacheTTLMs: 50, RevPollMs: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("public loader not healthy: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	request := func() (*http.Response, error) {
		req, err := http.NewRequest(http.MethodGet, public+"/", nil)
		if err != nil {
			return nil, err
		}
		req.Host = "stream.test"
		return client.Do(req)
	}
	stream, err := request()
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	reader := bufio.NewReader(stream.Body)
	first, err := reader.ReadString('|')
	if err != nil || first != "first|" {
		t.Fatalf("first stream chunk = %q, %v", first, err)
	}
	active.Store(2)
	var gotV2 bool
	var lastVersion string
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
		resp, err := request()
		if err != nil {
			t.Fatal(err)
		}
		lastVersion = resp.Header.Get("x-version")
		resp.Body.Close()
		if lastVersion == "v2" {
			gotV2 = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !gotV2 {
		t.Fatalf("new version did not become active while old response streamed; last header=%q", lastVersion)
	}
	last, err := io.ReadAll(reader)
	if err != nil || string(last) != "last" {
		t.Fatalf("old stream after version retirement = %q, %v", last, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestTenantDoWebSocketCrossesRpc asserts the ADR-184 DO transport model after
// dropping the tenant-visible WS binding: the tenant env holds NO platform
// transport or credential (CH_DO_CONNECT/PLATFORM/CELL_URL all absent), yet a
// Durable Object WebSocket upgrade still works end to end. The tenant-side
// facade (facades.js makeDOFromStub) calls the platform-side namespace
// entrypoint's fetch(request)/rpcObject methods (the DO id rides on the
// request); the platform worker owns the :7001 scoped token and mints the
// short-lived shard ticket, and the 101 + socket crosses workerLoader RPC as
// the return value of the entrypoint method (verified on the pinned workerd:
// the same 101 returned from an RpcTarget instance fails to serialize).
func TestTenantDoWebSocketCrossesRpc(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const probe = `
export default {
  async fetch(req, env) {
    const out = [];
    out.push("ws:" + (typeof env.CH_DO_CONNECT === "undefined" ? "absent" : "LEAKED"));
    out.push("platform:" + (typeof env.PLATFORM === "undefined" ? "absent" : "LEAKED"));
    out.push("cellUrl:" + (typeof env.CELL_URL === "undefined" ? "absent" : "LEAKED"));
    const inv = await env.ROOM.get("obj1").fetch("https://do.test/hello", { method: "POST" });
    out.push("http:" + inv.status + ":" + (await inv.text()));
    const up = await env.ROOM.get("obj1").fetch(new Request("https://do.test/ws", { headers: { Upgrade: "websocket" } }));
    if (!up.webSocket) return new Response(out.concat("wsStatus:" + up.status).join(" | "));
    const ws = up.webSocket;
    ws.accept();
    const hello = await new Promise((res) => { ws.addEventListener("message", (e) => res(String(e.data))); setTimeout(() => res("TIMEOUT"), 8000); });
    ws.send("from-tenant");
    const echo = await new Promise((res) => { ws.addEventListener("message", (e) => res(String(e.data))); setTimeout(() => res("TIMEOUT"), 8000); });
    out.push("status:" + up.status, "hello:" + hello, "echo:" + echo);
    return new Response(out.join(" | "));
  },
};
`

	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "ws.test", "worker": "probe"}},
		"workers": []any{map[string]any{
			"worker": "probe",
			"active": 1,
			"version": map[string]any{
				"number": 1, "bundle_sha": "shaWs",
				"bindings": []any{map[string]any{"type": "do", "name": "ROOM", "id": "Room"}},
			},
		}},
	}}}
	var connectTicket string
	stubURL := ""
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(probe))
		case "/v1/do/invoke":
			_, _ = w.Write([]byte("handled"))
		case "/v1/do/connect":
			if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
				// The owner leg: the platform worker connects here with the
				// ticket it minted, never with anything the tenant can see.
				connectTicket = r.Header.Get("Authorization")
				if _, err := wsHandshakeAndEcho(w, r); err != nil {
					t.Errorf("ws owner: %v", err)
				}
				return
			}
			// The lookup leg (cell-agent): return this same server as the owner.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"owner":  strings.TrimPrefix(stubURL, "http://"),
				"ticket": testDOTicket(),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()
	stubURL = stub.URL

	internalPort, publicPort := freePort(t), freePort(t)
	// cap-egress must reach the httptest stub (127.0.0.1 = "local").
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		EgressAllow: []string{"local"},
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("public loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	req, _ := http.NewRequest(http.MethodGet, public+"/probe", nil)
	req.Host = "ws.test"
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		"ws:absent", "platform:absent", "cellUrl:absent",
		"http:200:handled",
		"status:101", "hello:owner-hello", "echo:owner-echo:from-tenant",
	} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("probe %q missing in: %s", want, body)
		}
	}
	if verifyTestDOTicket(connectTicket) != nil {
		t.Fatalf("owner ticket = %q, want the platform-minted tkt", connectTicket)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestTenantDoWebSocketPassesThroughPublicLoader covers the outer workerLoader
// RPC boundary that a browser hits: the tenant returns the DO's 101 Response
// directly to user-runtime's public port, and the socket remains duplex. This
// is distinct from TestTenantDoWebSocketCrossesRpc, where tenant code consumes
// the socket and returns an ordinary HTTP response.
func TestTenantDoWebSocketPassesThroughPublicLoader(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const probe = `
export default {
  async fetch(req, env) {
    for (const key of ["CH_DO_CONNECT", "PLATFORM", "CELL_URL"]) {
      if (typeof env[key] !== "undefined") return new Response("leaked:" + key, { status: 500 });
    }
    return env.ROOM.get("obj1").fetch(req);
  },
};
`

	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "ws-public.test", "worker": "probe"}},
		"workers": []any{map[string]any{
			"worker": "probe",
			"active": 1,
			"version": map[string]any{
				"number": 1, "bundle_sha": "shaPublicWs",
				"bindings": []any{map[string]any{"type": "do", "name": "ROOM", "id": "Room"}},
			},
		}},
	}}}
	var connectTicket string
	stubURL := ""
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(probe))
		case "/v1/do/connect":
			if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
				connectTicket = r.Header.Get("Authorization")
				if _, err := wsHandshakeAndEcho(w, r); err != nil {
					t.Errorf("ws owner: %v", err)
				}
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"owner":  strings.TrimPrefix(stubURL, "http://"),
				"ticket": testDOTicket(),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()
	stubURL = stub.URL

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		EgressAllow: []string{"local"},
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	public := fmt.Sprintf("127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := noProxyClient().Get("http://" + public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("public loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	conn, err := net.DialTimeout("tcp", public, 5*time.Second)
	if err != nil {
		t.Fatalf("dial public loader: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := fmt.Fprintf(conn,
		"GET /socket HTTP/1.1\r\nHost: ws-public.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"); err != nil {
		t.Fatalf("write public handshake: %v", err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read public handshake: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("public handshake = %d %q, want 101", resp.StatusCode, body)
	}
	if got, err := wsReadText(reader); err != nil || got != "owner-hello" {
		t.Fatalf("public ws hello = %q, %v", got, err)
	}
	if err := wsWriteMaskedText(conn, "from-public"); err != nil {
		t.Fatalf("write public ws frame: %v", err)
	}
	if got, err := wsReadText(reader); err != nil || got != "owner-echo:from-public" {
		t.Fatalf("public ws echo = %q, %v", got, err)
	}
	if verifyTestDOTicket(connectTicket) != nil {
		t.Fatalf("owner ticket = %q, want public-tkt", connectTicket)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// wsHandshakeAndEcho completes a hand-rolled RFC 6455 handshake, sends one
// text frame and echoes the one masked client frame it reads. Dependency-free:
// the test only needs a single duplex exchange to prove the socket crossed the
// RPC boundary alive.
func wsHandshakeAndEcho(w http.ResponseWriter, r *http.Request) (string, error) {
	key := r.Header.Get("Sec-WebSocket-Key")
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	conn, buf, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if _, err := fmt.Fprintf(buf,
		"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
		base64.StdEncoding.EncodeToString(sum[:])); err != nil {
		return "", err
	}
	if err := wsWriteText(buf, "owner-hello"); err != nil {
		return "", err
	}
	msg, err := wsReadText(buf.Reader)
	if err != nil {
		return "", err
	}
	return msg, wsWriteText(buf, "owner-echo:"+msg)
}

func wsWriteText(w *bufio.ReadWriter, s string) error {
	b := []byte(s)
	hdr := []byte{0x81, byte(len(b))}
	if len(b) >= 126 {
		return fmt.Errorf("test frame too large: %d", len(b))
	}
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	return w.Flush()
}

func wsWriteMaskedText(w io.Writer, s string) error {
	b := []byte(s)
	if len(b) >= 126 {
		return fmt.Errorf("test frame too large: %d", len(b))
	}
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}
	frame := make([]byte, 6+len(b))
	frame[0] = 0x81
	frame[1] = 0x80 | byte(len(b))
	copy(frame[2:6], mask[:])
	for i := range b {
		frame[6+i] = b[i] ^ mask[i%len(mask)]
	}
	_, err := w.Write(frame)
	return err
}

func wsReadText(r *bufio.Reader) (string, error) {
	h := make([]byte, 2)
	if _, err := io.ReadFull(r, h); err != nil {
		return "", err
	}
	n := int(h[1] & 0x7f)
	switch n {
	case 126:
		ext := make([]byte, 2)
		if _, err := io.ReadFull(r, ext); err != nil {
			return "", err
		}
		n = int(ext[0])<<8 | int(ext[1])
	case 127:
		ext := make([]byte, 8)
		if _, err := io.ReadFull(r, ext); err != nil {
			return "", err
		}
		n = int(ext[4])<<24 | int(ext[5])<<16 | int(ext[6])<<8 | int(ext[7])
	}
	var mask []byte
	if h[1]&0x80 != 0 {
		mask = make([]byte, 4)
		if _, err := io.ReadFull(r, mask); err != nil {
			return "", err
		}
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(r, p); err != nil {
		return "", err
	}
	if h[0]&0x0f == 0x8 {
		return "", io.EOF
	}
	for i := range p {
		if mask != nil {
			p[i] ^= mask[i%4]
		}
	}
	return string(p), nil
}

// TestWorkflowStepsStubIsScoped proves that workflow callbacks receive their
// identity from the trusted dispatcher capability, not tenant-visible env or
// event data (ADR-184).
func TestWorkflowStepsStubIsScoped(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	var mu sync.Mutex
	var seen []string
	var attempts []map[string]any
	var stepTraces []string
	const probe = `
import { WorkflowEntrypoint } from "cloudflare:workers";
export class Probe extends WorkflowEntrypoint {
  async run(event, step) {
    return step.do("secure", async () => "ok:" + event.payload.ns);
  }
}
`
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(probe))
		case "/v1/internal/worker/bindings":
			_, _ = w.Write([]byte(`{"bindings":{},"vars":{}}`))
		case "/v1/logs":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var req collectorlog.ExportLogsServiceRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			for _, resource := range req.ResourceLogs {
				for _, scope := range resource.ScopeLogs {
					for _, rec := range scope.LogRecords {
						attrs := map[string]any{}
						for _, attr := range rec.Attributes {
							if attr.Value.GetBoolValue() {
								attrs[attr.Key] = "true"
								continue
							}
							attrs[attr.Key] = attr.Value.GetStringValue()
						}
						if rec.Body.GetStringValue() == "invocation" {
							attrs["cellhive.trace_id"] = fmt.Sprintf("%x", rec.TraceId)
							attempts = append(attempts, attrs)
						}
					}
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/v1/internal/workflow/state", "/v1/internal/workflow/step", "/v1/internal/workflow/attempt", "/v1/internal/workflow/finish":
			mu.Lock()
			seen = append(seen, r.URL.RawQuery)
			stepTraces = append(stepTraces, r.Header.Get("traceparent"))
			mu.Unlock()
			switch r.URL.Path {
			case "/v1/internal/workflow/state":
				_, _ = w.Write([]byte(`{"status":"running"}`))
			case "/v1/internal/workflow/step":
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"found":false}`))
				} else {
					_, _ = w.Write([]byte(`{"ok":true}`))
				}
			case "/v1/internal/workflow/attempt":
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"attempts":0}`))
				} else {
					_, _ = w.Write([]byte(`{"ok":true}`))
				}
			default:
				_, _ = w.Write([]byte(`{"ok":true}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InvocationLogging: true, OTLPLogsURL: stub.URL,
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	internal := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(internal + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	payload, _ := json.Marshal(map[string]any{
		"namespace": "acme", "worker": "probe", "bundle_sha": "shaSteps",
		"workflow": "MY_WF", "class_name": "Probe", "id": "i1", "run_token": "trusted-run",
		"params": base64.StdEncoding.EncodeToString([]byte(`{"ns":"evil","workflow":"EVIL_WF","id":"evil-id","run":"evil-run"}`)),
	})
	req, _ := http.NewRequest(http.MethodPost, internal+"/v1/workflows/run", bytes.NewReader(payload))
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode workflow response %q: %v", body, err)
	}
	if out["status"] != "complete" {
		t.Fatalf("workflow run = %+v", out)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attempts) != 1 || attempts[0]["cellhive.outcome"] != "success" || attempts[0]["cellhive.event_type"] != "workflow" || attempts[0]["cellhive.resource"] != "MY_WF" {
		t.Fatalf("workflow invocation OTLP records = %+v", attempts)
	}
	if attempts[0]["cellhive.request_id"] != attempts[0]["cellhive.invocation_id"] {
		t.Fatalf("workflow invocation correlation = %+v", attempts)
	}
	if _, ok := attempts[0]["cellhive.logs"]; ok {
		t.Fatalf("console must not be embedded in the invocation export: %+v", attempts[0])
	}
	wantTrace, _ := attempts[0]["cellhive.trace_id"].(string)
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(wantTrace) {
		t.Fatalf("workflow trace id = %+v", attempts[0])
	}
	for _, tp := range stepTraces {
		if !regexp.MustCompile(`^00-` + wantTrace + `-`).MatchString(tp) {
			t.Fatalf("workflow step traceparent = %q, want trace %q", tp, wantTrace)
		}
	}
	if len(seen) == 0 {
		t.Fatal("workflow state endpoint was never reached")
	}
	for _, qs := range seen {
		q, err := url.ParseQuery(qs)
		if err != nil {
			t.Fatalf("parse query %q: %v", qs, err)
		}
		if q.Get("ns") != "acme" || q.Get("workflow") != "MY_WF" || q.Get("id") != "i1" || q.Get("run") != "trusted-run" {
			t.Fatalf("workflow capability identity was not dispatcher-bound: %q", qs)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestTenantEnvHasNoPlatformCredentials asserts the ADR-074 boundary with real
// workerd: the tenant env object carries no internal/platform credential —
// env.CELL_TOKEN must be absent — and the wrapper's module-scope
// __cellhivePlatform const must stay invisible to tenant code (module scope is
// isolated per module, unlike the shared env object).
func TestTenantEnvHasNoPlatformCredentials(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}

	const leakProbe = `
import { env as workerEnv } from "cloudflare:workers";
export default {
  async fetch(req, env) {
    return Response.json({
      keys: Object.keys(env).sort(),
      importedKeys: Object.keys(workerEnv).sort(),
      doType: typeof env.DO,
      handler: { chPlatform: env.CH_PLATFORM === "user-value" ? "user-value" : typeof env.CH_PLATFORM, cellToken: typeof env.CELL_TOKEN === "undefined" ? "absent" : "LEAKED", cellUrl: typeof env.CELL_URL === "undefined" ? "absent" : "LEAKED-URL", platform: typeof env.PLATFORM === "undefined" ? "absent" : "LEAKED-TRANSPORT" },
      imported: { chPlatform: workerEnv.CH_PLATFORM === "user-value" ? "user-value" : typeof workerEnv.CH_PLATFORM, cellToken: typeof workerEnv.CELL_TOKEN === "undefined" ? "absent" : "LEAKED", cellUrl: typeof workerEnv.CELL_URL === "undefined" ? "absent" : "LEAKED-URL", platform: typeof workerEnv.PLATFORM === "undefined" ? "absent" : "LEAKED-TRANSPORT" },
      globalLeak: typeof globalThis.__cellhivePlatform === "undefined" ? "absent" : "LEAKED",
      logToken: typeof env.LOG_TOKEN === "undefined" ? "absent" : "LEAKED",
    });
  },
};
`

	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "probe.test", "worker": "probe"}},
		"workers": []any{map[string]any{
			"worker":  "probe",
			"active":  1,
			"version": map[string]any{"number": 1, "bundle_sha": "shaProbe", "vars": map[string]string{}},
		}},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(leakProbe))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	dir := t.TempDir()
	capnpPath, err := Render(dir, Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("public loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	req, _ := http.NewRequest(http.MethodGet, public+"/probe", nil)
	req.Host = "probe.test"
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var out struct {
		Keys         []string          `json:"keys"`
		ImportedKeys []string          `json:"importedKeys"`
		DoType       string            `json:"doType"`
		Handler      map[string]string `json:"handler"`
		Imported     map[string]string `json:"imported"`
		GlobalLeak   string            `json:"globalLeak"`
		LogToken     string            `json:"logToken"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	t.Logf("empty tenant env response: %s", body)
	if len(out.Keys) != 0 || len(out.ImportedKeys) != 0 || out.DoType != "undefined" {
		t.Fatalf("undeclared tenant env: %s", body)
	}
	for name, got := range map[string]map[string]string{"handler": out.Handler, "imported": out.Imported} {
		if got["chPlatform"] != "undefined" {
			t.Fatalf("%s env CH_PLATFORM = %q, want undefined", name, got["chPlatform"])
		}
		for key, want := range map[string]string{"cellToken": "absent", "cellUrl": "absent", "platform": "absent"} {
			if got[key] != want {
				t.Fatalf("%s env %s = %q, want %q", name, key, got[key], want)
			}
		}
	}
	if out.GlobalLeak != "absent" {
		t.Fatalf("platform consts leaked into tenant global scope")
	}
	if out.LogToken != "absent" {
		t.Fatalf("log token leaked into tenant env")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// TestUserRuntimeEnvUserOwned exercises every user-runtime execution surface
// against pinned workerd.  These names intentionally collide with former
// platform env names: a tenant owns both their presence and their values.
func TestUserRuntimeEnvUserOwned(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	names := []string{"CH_PLATFORM", "CELL_URL", "CELL_TOKEN", "PLATFORM", "LOG_NS", "LOG_WORKER", "LOG_TOKEN", "WF_NS", "WF_NAME", "WF_ID", "WF_RUN_TOKEN", "__cellhive_test"}
	vars := make(map[string]string, len(names))
	for _, name := range names {
		vars[name] = "tenant-value:" + name
	}

	const probe = `
import { env as workerEnv, WorkflowEntrypoint } from "cloudflare:workers";
const names = ["CH_PLATFORM", "CELL_URL", "CELL_TOKEN", "PLATFORM", "LOG_NS", "LOG_WORKER", "LOG_TOKEN", "WF_NS", "WF_NAME", "WF_ID", "WF_RUN_TOKEN", "__cellhive_test"];
function snapshot(env) {
  return { keys: Object.keys(env).sort(), values: Object.fromEntries(names.map((name) => [name, env[name]])) };
}
export class Api {
  constructor(ctx, env) { this.param = snapshot(env); this.self = snapshot(this.env = env); }
  probe() { return { param: this.param, self: this.self, imported: snapshot(workerEnv) }; }
}
export class ProbeWorkflow extends WorkflowEntrypoint {
  constructor(ctx, env) { super(ctx, env); this.param = snapshot(env); this.self = snapshot(this.env); }
  run() { return { param: this.param, self: this.self, imported: snapshot(workerEnv) }; }
}
export default {
  fetch(req, env) { return Response.json({ handler: snapshot(env), imported: snapshot(workerEnv) }); },
  queue(batch, env) { return snapshot(env); },
  scheduled(event, env) { return snapshot(env); },
};
`

	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "probe"}},
		"workers": []any{map[string]any{"worker": "probe", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaEnvUserOwned", "vars": vars,
		}}},
	}}}
	var workflowOutput string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(probe))
		case "/v1/internal/workflow/finish":
			body, _ := io.ReadAll(r.Body)
			decoded, _ := base64.StdEncoding.DecodeString(string(body))
			workflowOutput = string(decoded)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	internal := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	assertSnapshot := func(surface, raw string) {
		t.Helper()
		var got struct {
			Keys   []string          `json:"keys"`
			Values map[string]string `json:"values"`
		}
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("%s decode snapshot %q: %v", surface, raw, err)
		}
		wantKeys := append([]string(nil), names...)
		sort.Strings(wantKeys)
		if !slices.Equal(got.Keys, wantKeys) {
			t.Fatalf("%s env keys = %q, want exactly %q", surface, got.Keys, wantKeys)
		}
		if !reflect.DeepEqual(got.Values, vars) {
			t.Fatalf("%s env values = %#v, want %#v", surface, got.Values, vars)
		}
	}
	assertSnapshots := func(surface, raw string, wantCount int) {
		t.Helper()
		var got map[string]json.RawMessage
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("%s decode snapshots %q: %v", surface, raw, err)
		}
		if len(got) != wantCount {
			t.Fatalf("%s snapshots = %d, want %d", surface, len(got), wantCount)
		}
		for name, snapshot := range got {
			assertSnapshot(surface+"/"+name, string(snapshot))
		}
	}
	assertSnapshotValue := func(surface string, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("%s marshal snapshot: %v", surface, err)
		}
		assertSnapshot(surface, string(raw))
	}
	post := func(path string, payload map[string]any) map[string]any {
		t.Helper()
		body, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, internal+path, bytes.NewReader(body))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		body, _ = io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s = %d: %s", path, resp.StatusCode, body)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("POST %s decode %q: %v", path, body, err)
		}
		return out
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("public fetch = %d: %s", resp.StatusCode, body)
	}
	assertSnapshots("public-fetch", body, 2)
	common := map[string]any{"namespace": "acme", "worker": "probe", "bundle_sha": "shaEnvUserOwned", "version": 1, "bindings": map[string]any{}, "vars": vars}
	queue := maps.Clone(common)
	queue["queue"] = "q"
	queue["messages"] = []any{map[string]any{"id": "m1", "body": "eA==", "content_type": "text/plain", "attempts": 1}}
	assertSnapshotValue("queue", post("/v1/queues/dispatch", queue)["result"])
	timer := maps.Clone(common)
	timer["kind"], timer["scheduled_time_ms"] = "cron", int64(1)
	assertSnapshotValue("scheduled", post("/v1/timers/dispatch", timer)["result"])
	service := maps.Clone(common)
	service["entrypoint"], service["method"] = "Api", "probe"
	serviceResult, _ := json.Marshal(post("/v1/services/run", service)["result"])
	assertSnapshots("service-rpc", string(serviceResult), 3)
	workflow := maps.Clone(common)
	workflow["workflow"], workflow["class_name"], workflow["id"], workflow["run_token"] = "wf", "ProbeWorkflow", "i1", "run1"
	workflow["params"] = base64.StdEncoding.EncodeToString([]byte(`{}`))
	if out := post("/v1/workflows/run", workflow); out["status"] != "complete" {
		t.Fatalf("workflow = %#v", out)
	}
	assertSnapshots("workflow-constructor", workflowOutput, 3)

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workerWithFallback = `
export default {
  async fetch() { return new Response("worker-fallback"); },
};
`

// TestUserRuntimePublicLoaderServesAssets verifies the static asset pipeline on
// real workerd: index, content types, ETag/304, _headers, _redirects, fallback.
func TestUserRuntimePublicLoaderServesAssets(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const assetsToken = "aTok"
	assets := map[string]string{
		"index.html": "<h1>home</h1>",
		"style.css":  "body{}",
		"_redirects": "# comment\n/old /new 301\n",
		"_headers":   "/*\n  X-Global: g\n/style.css\n  X-Asset: yes\n",
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{
			"worker": "web", "active": 1,
			"version": map[string]any{"number": 1, "bundle_sha": "shaWeb", "assets_sha": assetsToken},
		}},
	}}}
	var seen []string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(workerWithFallback))
		case "/v1/internal/asset-url":
			w.WriteHeader(http.StatusNotImplemented)
		case "/v1/internal/asset":
			path := strings.TrimPrefix(r.URL.Query().Get("path"), "/")
			seen = append(seen, path)
			body, ok := assets[path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(body))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() { t.Logf("asset paths requested: %v", seen) })
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	get := func(path string, headers map[string]string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, public+path, nil)
		req.Host = "app.test"
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		return resp
	}

	// index.html + content type
	r1 := get("/", nil)
	b1, _ := io.ReadAll(r1.Body)
	r1.Body.Close()
	if r1.StatusCode != 200 || string(b1) != "<h1>home</h1>" || !strings.HasPrefix(r1.Header.Get("content-type"), "text/html") {
		t.Fatalf("index = %d %q %q", r1.StatusCode, b1, r1.Header.Get("content-type"))
	}
	etag := r1.Header.Get("etag")
	if etag == "" {
		t.Fatal("missing etag")
	}

	// 304 on If-None-Match
	r2 := get("/", map[string]string{"if-none-match": etag})
	r2.Body.Close()
	if r2.StatusCode != 304 {
		t.Fatalf("if-none-match status = %d, want 304", r2.StatusCode)
	}

	// _headers applies to style.css and globally
	r3 := get("/style.css", nil)
	r3.Body.Close()
	if r3.Header.Get("X-Asset") != "yes" || r3.Header.Get("X-Global") != "g" {
		t.Fatalf("header rules not applied: %v", r3.Header)
	}

	// _redirects
	r4 := get("/old", nil)
	r4.Body.Close()
	if r4.StatusCode != 301 || r4.Header.Get("location") != "/new" {
		t.Fatalf("redirect = %d %q", r4.StatusCode, r4.Header.Get("location"))
	}

	// fallback to worker on asset miss
	r5 := get("/dynamic", nil)
	b5, _ := io.ReadAll(r5.Body)
	r5.Body.Close()
	if r5.StatusCode != 200 || string(b5) != "worker-fallback" {
		t.Fatalf("fallback = %d %q", r5.StatusCode, b5)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const scheduledTenantBundle = `
export default {
  async fetch() { return new Response("tenant"); },
  async scheduled(event, env, ctx) { if(event.cron === "no-retry") { event.noRetry(); throw new Error("intentional failure"); } if(event.cron === "retry") throw new Error("retry failure"); return "scheduled:" + event.cron + ":" + event.scheduledTime; },
};
`

// TestUserRuntimeDispatchesTimerToTenantHandler verifies the scheduled() path on
// real workerd: a timer dispatch loads the tenant and calls its scheduled()
// handler (ADR-070).
func TestUserRuntimeDispatchesTimerToTenantHandler(t *testing.T) {
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/internal/bundle" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(scheduledTenantBundle))
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: key, DispatchToken: key,
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	payload := map[string]any{
		"namespace": "demo", "worker": "cron", "bundle_sha": "sha1",
		"kind": "cron", "scheduled_time_ms": 1700000000000, "cron": "0 * * * *",
	}
	body, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/timers/dispatch", bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	if err := bearertoken.SetInternal(req, key, "dispatch"); err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("dispatch: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		OK     bool   `json:"ok"`
		Result string `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !out.OK || out.Result != "scheduled:0 * * * *:1700000000000" {
		t.Fatalf("scheduled result = %d %+v", resp.StatusCode, out)
	}
	for _, cron := range []string{"no-retry", "retry"} {
		payload["cron"] = cron
		body, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, base+"/v1/timers/dispatch", bytes.NewReader(body))
		if err := bearertoken.SetInternal(req, key, "dispatch"); err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var result map[string]any
		err = json.NewDecoder(res.Body).Decode(&result)
		res.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if cron == "no-retry" && (res.StatusCode != 200 || result["no_retry"] != true || result["ok"] != false) {
			t.Fatalf("noRetry = %d %+v", res.StatusCode, result)
		}
		if cron == "retry" && res.StatusCode != 500 {
			t.Fatalf("retry = %d %+v", res.StatusCode, result)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

// startLoader boots a user-runtime against a stub cell-agent and returns the
// public base URL plus a stop function. proj is the routing projection JSON;
// assets maps asset paths (no leading slash) to bodies; bundle is the tenant JS.
func startLoader(t *testing.T, proj map[string]any, assets map[string]string, bundle string) (public string, stop func()) {
	t.Helper()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(bundle))
		case "/v1/internal/asset-url":
			w.WriteHeader(http.StatusNotImplemented)
		case "/v1/internal/asset":
			body, ok := assets[strings.TrimPrefix(r.URL.Query().Get("path"), "/")]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(body))
		default:
			http.NotFound(w, r)
		}
	}))
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"), InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	base := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Cleanup(stub.Close)
	return base, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("workerd did not exit after cancel")
		}
	}
}

func projectWithAssets(cfg map[string]any) map[string]any {
	version := map[string]any{"number": 1, "bundle_sha": "shaWeb", "assets_sha": "aTok"}
	if cfg != nil {
		version["assets"] = cfg
	}
	return map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers":   []any{map[string]any{"worker": "web", "active": 1, "version": version}},
	}}}
}

func fetchHost(t *testing.T, client *http.Client, base, path string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, base+path, nil)
	req.Host = "app.test"
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(body)
}

func TestUserRuntimeAssetRouterConfig(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	client := noProxyClient()
	baseAssets := map[string]string{"index.html": "<h1>home</h1>", "404.html": "<h1>nope</h1>"}

	t.Run("single-page-application", func(t *testing.T) {
		public, stop := startLoader(t, projectWithAssets(map[string]any{"not_found_handling": "single-page-application"}), baseAssets, workerWithFallback)
		defer stop()
		resp, body := fetchHost(t, client, public, "/unknown/route")
		if resp.StatusCode != 200 || body != "<h1>home</h1>" {
			t.Fatalf("SPA fallback = %d %q", resp.StatusCode, body)
		}
	})

	t.Run("404-page", func(t *testing.T) {
		public, stop := startLoader(t, projectWithAssets(map[string]any{"not_found_handling": "404-page"}), baseAssets, workerWithFallback)
		defer stop()
		resp, body := fetchHost(t, client, public, "/unknown/route")
		if resp.StatusCode != 404 || body != "<h1>nope</h1>" {
			t.Fatalf("404-page = %d %q", resp.StatusCode, body)
		}
	})

	t.Run("run-worker-first", func(t *testing.T) {
		public, stop := startLoader(t, projectWithAssets(map[string]any{"run_worker_first": true}), baseAssets, workerWithFallback)
		defer stop()
		// "/" has an index.html asset, but the worker runs first.
		resp, body := fetchHost(t, client, public, "/")
		if resp.StatusCode != 200 || body != "worker-fallback" {
			t.Fatalf("worker-first = %d %q", resp.StatusCode, body)
		}
	})

	t.Run("run-worker-first-paths", func(t *testing.T) {
		public, stop := startLoader(t, projectWithAssets(map[string]any{"run_worker_first_paths": []string{"/api"}}), baseAssets, workerWithFallback)
		defer stop()
		if _, body := fetchHost(t, client, public, "/api/x"); body != "worker-fallback" {
			t.Fatalf("/api should run the worker first: %q", body)
		}
		if _, body := fetchHost(t, client, public, "/"); body != "<h1>home</h1>" {
			t.Fatalf("/ should serve the asset first: %q", body)
		}
	})
}

func TestUserRuntimeAssetsBindingFetchesVersionAssets(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := projectWithAssets(map[string]any{"binding": "ASSETS"})
	bundle := `export default { async fetch(req, env) { return env.ASSETS.fetch(new Request(new URL("/index.html", req.url))); } };`
	public, stop := startLoader(t, proj, map[string]string{"index.html": "react-shell"}, bundle)
	defer stop()
	resp, body := fetchHost(t, noProxyClient(), public, "/api/data")
	if resp.StatusCode != 200 || body != "react-shell" {
		t.Fatalf("ASSETS.fetch = %d %q", resp.StatusCode, body)
	}
}

const kvTenantBundle = `
export default {
  async fetch(req, env) {
    const values = await Promise.all([env.KV.get("a"), env.KV.get("missing"), env.KV.get("b")]);
    return Response.json({ values });
  },
};
`

// TestUserRuntimePublicLoaderBuildsBindingFacades closes the previously-untested
// facade path: the loader mints a scoped token, builds the tenant env from it,
// and the tenant's env.KV call reaches the cell-agent KV endpoint carrying the
// scope token (while the internal token stays platform-only).
func TestUserRuntimePublicLoaderBuildsBindingFacades(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaWeb",
			"bindings": []any{map[string]any{"type": "kv", "name": "KV", "id": "acme/__kv__/main"}},
		}}},
	}}}

	var kvMu sync.Mutex
	var kvScope, kvInternal, kvPath string
	var kvRequests int
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(kvTenantBundle))
		case "/v1/kv/get":
			kvMu.Lock()
			kvRequests++
			kvPath = r.URL.Path
			kvScope = r.Header.Get("Authorization")
			kvInternal = r.Header.Get("x-cellhive-internal-token")
			kvMu.Unlock()
			if r.URL.Query().Get("key") == "missing" {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(r.URL.Query().Get("key")))
		case "/v1/kv/get-batch":
			kvMu.Lock()
			kvRequests++
			kvPath = r.URL.Path
			kvScope = r.Header.Get("Authorization")
			kvInternal = r.Header.Get("x-cellhive-internal-token")
			kvMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{
				map[string]any{"found": true, "value": base64.StdEncoding.EncodeToString([]byte("a"))},
				map[string]any{"found": false},
				map[string]any{"found": true, "value": base64.StdEncoding.EncodeToString([]byte("b"))},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()

	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Readiness (ADR-156): /ready must work *before* any tenant traffic — it
	// refreshes the projection on demand instead of waiting for the request-path
	// poll. The stub's projection is available, so the first probe is 200.
	rReady, readyBody := fetchHost(t, client, public, "/ready")
	if rReady.StatusCode != 200 || !strings.Contains(readyBody, `"ready":true`) ||
		!strings.Contains(readyBody, `"cell":"ok"`) || !strings.Contains(readyBody, `"projection_age_ms"`) {
		t.Fatalf("/ready (no traffic yet) = %d %s, want 200 ready+cell ok", rReady.StatusCode, readyBody)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != `{"values":["a",null,"b"]}` {
		t.Fatalf("tenant KV response = %d %q", resp.StatusCode, body)
	}
	kvMu.Lock()
	requests, path := kvRequests, kvPath
	kvMu.Unlock()
	if requests != 1 || path != "/v1/kv/get-batch" {
		t.Fatalf("KV backend calls = %d at %q, want one batched request", requests, path)
	}
	// The loader computed the token locally; a real Go verifier accepts it,
	// proving JS/Go canonical JSON agreement (ADR-074).
	claims, err := verifyTestBindingJWT(kvScope)
	if err != nil {
		t.Fatalf("JS-minted token did not verify: %v (token=%q)", err, kvScope)
	}
	if claims.Namespace != "acme" || claims.Kind != "kv" || claims.Name != "KV" || claims.Resource != "acme/__kv__/main" || claims.Worker != "web" || claims.Version != 1 || claims.ExpiresAt <= claims.IssuedAt {
		t.Fatalf("claims = %+v", claims)
	}
	// The broad internal token must not be sent from the tenant-adjacent worker.
	if kvInternal != "" {
		t.Fatalf("internal token leaked to binding call: %q", kvInternal)
	}

	// A wrong internal token must not be able to drain the entry runtime.
	badReq, _ := http.NewRequest(http.MethodPost, public+"/drain", nil)
	badReq.Host = "app.test"
	badReq.Header.Set("x-cellhive-internal-token", "wrong")
	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("drain (bad token): %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("drain with bad token = %d, want 401", badResp.StatusCode)
	}
	// The correct token flips readiness to 503 draining.
	drainReq, _ := http.NewRequest(http.MethodPost, public+"/drain", nil)
	drainReq.Host = "app.test"
	drainReq.Header.Set("Authorization", testJWTAuthorization("internal"))
	drainResp, err := client.Do(drainReq)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	drainResp.Body.Close()
	if drainResp.StatusCode != http.StatusOK {
		t.Fatalf("drain = %d", drainResp.StatusCode)
	}
	r, b := fetchHost(t, client, public, "/ready")
	if r.StatusCode != http.StatusServiceUnavailable || !strings.Contains(b, `"reason":"draining"`) {
		t.Fatalf("/ready after drain = %d %s, want 503 draining", r.StatusCode, b)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const doTenantBundle = `
export default {
  async fetch(req, env) {
    const stub = env.ROOM.get(env.ROOM.idFromName("a1"));
    const r = await stub.fetch("http://do/hello", { method: "POST", body: "hi" });
    return new Response("do:" + (await r.text()));
  },
};
`

// TestUserRuntimeDurableObjectBinding covers ADR-080: the loader builds a `do`
// binding whose facade calls the cell-agent placement proxy with a `do`-scoped
// token (worker/bundle/class are pinned platform-side).
func TestUserRuntimeDurableObjectBinding(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaWeb", "storage_id": "ds_test",
			"bindings": []any{map[string]any{"type": "do", "name": "ROOM", "id": "Room"}},
		}}},
	}}}

	var doBody map[string]any
	var doToken string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(doTenantBundle))
		case "/v1/do/invoke":
			doToken = r.Header.Get("Authorization")
			_ = json.NewDecoder(r.Body).Decode(&doBody)
			_, _ = w.Write([]byte("handled"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "do:handled" {
		t.Fatalf("DO binding response = %d %q", resp.StatusCode, body)
	}
	// The `do`-scoped token verifies, and platform identity is pinned.
	claims, err := verifyTestBindingJWT(doToken)
	if err != nil || claims.Kind != "do" || claims.Name != "ROOM" || claims.Namespace != "acme" {
		t.Fatalf("do token claims = %+v, %v", claims, err)
	}
	if doBody["class"] != "Room" || doBody["worker"] != "web" || doBody["bundle_sha"] != "shaWeb" || doBody["id"] != "a1" || doBody["storage_id"] != "ds_test" {
		t.Fatalf("do invoke body = %+v", doBody)
	}
	req := doBody["request"].(map[string]any)
	if req["method"] != "POST" || req["body_base64"] != "aGk=" {
		t.Fatalf("do request = %+v", req)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const doRPCTenantBundle = `
export default {
  async fetch(req, env) {
    const stub = env.ROOM.getByName("a1");
    const m = await stub.echoMap(1, "x");
    let out = (m instanceof Map ? "map" : "not-map") + ":" + m.get("a");
    try { await stub.boom(); out += ":no-throw"; }
    catch (e) { out += ":" + (e.code || "") + ":" + e.message; }
    return new Response(out);
  },
};
`

// TestUserRuntimeDurableObjectRPC covers ADR-162 end to end through the real
// user-runtime: env.ROOM.getByName(id).method(...) serializes tagged args over
// /v1/do/invoke, decodes the tagged result back into a live Map, and rebuilds a
// thrown structured error (code/message) on the tenant side.
func TestUserRuntimeDurableObjectRPC(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaRPC", "storage_id": "ds_rpc",
			"bindings": []any{map[string]any{"type": "do", "name": "ROOM", "id": "Room"}},
		}}},
	}}}

	var mu sync.Mutex
	var calls []map[string]any
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(doRPCTenantBundle))
		case "/v1/do/invoke":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			calls = append(calls, body)
			mu.Unlock()
			rpc, _ := body["rpc"].(map[string]any)
			w.Header().Set("content-type", "application/json")
			switch rpc["method"] {
			case "echoMap":
				_, _ = w.Write([]byte(`{"ok":true,"result":{"t":"Map","i":0,"v":[["a",1]]}}`))
			case "boom":
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"do_rpc_error","name":"Error","message":"kaboom"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"do_rpc_method_not_found","message":"nope"}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "map:1:do_rpc_error:kaboom" {
		t.Fatalf("DO rpc response = %d %q", resp.StatusCode, body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(calls))
	}
	if calls[0]["kind"] != "rpc" || calls[1]["kind"] != "rpc" {
		t.Fatalf("rpc envelopes = %+v", calls)
	}
	rpc0, _ := calls[0]["rpc"].(map[string]any)
	if rpc0["method"] != "echoMap" {
		t.Fatalf("first rpc = %+v", rpc0)
	}
	args, _ := rpc0["args"].(map[string]any)
	if args["t"] != "a" {
		t.Fatalf("tagged args = %+v", args)
	}
	vals, _ := args["v"].([]any)
	if len(vals) != 2 || vals[0] != float64(1) || vals[1] != "x" {
		t.Fatalf("args values = %+v", vals)
	}
	rpc1, _ := calls[1]["rpc"].(map[string]any)
	if rpc1["method"] != "boom" {
		t.Fatalf("second rpc = %+v", rpc1)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const r2d1FidelityTenant = `
export default {
  async fetch(req, env) {
    const put = await env.BUCKET.put("k", "hello", { httpMetadata: { contentType: "text/plain" }, customMetadata: { who: "bob" } });
    const conditionalPut = await env.BUCKET.put("k", "overwrite", { onlyIf: { etagMatches: "wrong" } });
    const conditionalGet = await env.BUCKET.get("k", { onlyIf: { etagMatches: "wrong" } });
    const got = await env.BUCKET.get("k");
    const head = await env.BUCKET.head("k");
    const list = await env.BUCKET.list({ prefix: "k" });
    const dl = await env.BUCKET.list({ prefix: "", delimiter: "/", include: ["httpMetadata"] });
    const run = await env.DB.prepare("INSERT INTO t (v) VALUES (?)").bind("x").run();
    let err = "";
    try { await env.DB.prepare("boom").run(); } catch (e) { err = e.name + ":" + (e.code || ""); }
    const batch = await env.DB.batch([
      env.DB.prepare("INSERT INTO blobs(v) VALUES (?)").bind(new Uint8Array([1, 2, 3])),
    ]);
     const raw = await env.DB.prepare("SELECT v FROM blobs").raw({ columnNames: true });
     const session = env.DB.withSession("first-primary");
     const sessionRows = await session.prepare("SELECT v FROM blobs").all();
     const dump = await env.DB.dump();
     return Response.json({
      put,
      conditionalPut, conditionalGet,
      head,
      list: { n: list.objects.length, truncated: list.truncated, cursor: list.cursor, first: list.objects[0] },
      listDl: { prefixes: dl.delimitedPrefixes, hm: (dl.objects[0] && dl.objects[0].httpMetadata && dl.objects[0].httpMetadata.contentType) || "" },
      got: {
        key: got.key, size: got.size, etag: got.etag, httpEtag: got.httpEtag, version: got.version,
        ct: got.httpMetadata.contentType, who: got.customMetadata.who, md5: got.checksums.md5,
        text: await got.text(), bodyUsed: got.bodyUsed,
      },
       run: run.meta,
       runResults: run.results,
      batch: batch[0].meta,
       raw,
       session: { rows: sessionRows.results.length, bookmark: session.getBookmark() },
       dumpSize: dump.byteLength,
       err,
    });
  },
};
`

// TestUserRuntimeR2ObjectFidelityAndD1Meta covers the R2/D1 contract-fidelity
// work: R2Object fields survive the RPC boundary (workerd serializes the data
// fields by value and the body methods as RpcStubs), list surfaces
// truncated/cursor, put() carries http/custom metadata and checksums, and D1
// run() meta exposes last_row_id while errors map to D1_ERROR.
func TestUserRuntimeR2ObjectFidelityAndD1Meta(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaFid",
			"bindings": []any{
				map[string]any{"type": "d1", "name": "DB", "id": "acme/db"},
				map[string]any{"type": "r2", "name": "BUCKET", "id": "acme/bucket"},
			},
		}}},
	}}}

	var mu sync.Mutex
	stored := map[string]string{}
	var putHTTP, putCustom, listDelim, listInclude string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(r2d1FidelityTenant))
		case "/v1/r2/object":
			key := r.URL.Query().Get("key")
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodPut:
				if r.Header.Get("x-cellhive-r2-only-if") != "" {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				b, _ := io.ReadAll(r.Body)
				stored[key] = string(b)
				putHTTP = r.Header.Get("x-cellhive-r2-http-metadata")
				putCustom = r.Header.Get("x-cellhive-r2-custom-metadata")
				w.Header().Set("etag", "etag1")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"key": key, "size": len(b), "etag": "etag1", "httpEtag": `"etag1"`, "version": "",
					"uploaded": "2026-09-18T00:00:00Z", "httpMetadata": map[string]string{"contentType": "text/plain"},
					"customMetadata": map[string]string{"who": "bob"}, "checksums": map[string]string{"md5": "abc"},
				})
			default:
				if r.Header.Get("x-cellhive-r2-only-if") != "" {
					w.WriteHeader(http.StatusNotModified)
					return
				}
				v, ok := stored[key]
				if !ok {
					http.NotFound(w, r)
					return
				}
				meta, _ := json.Marshal(map[string]any{
					"http": map[string]string{"contentType": "text/plain"}, "custom": map[string]string{"who": "bob"},
					"md5": "abc", "size": len(v), "uploaded_ms": int64(1758153600000),
				})
				w.Header().Set("etag", "etag1")
				w.Header().Set("x-cellhive-r2-meta", base64.StdEncoding.EncodeToString(meta))
				if r.URL.Query().Get("head") == "1" {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"key": key, "size": len(v), "etag": "etag1", "httpEtag": `"etag1"`, "version": "",
						"uploaded": "2026-09-18T00:00:00Z", "httpMetadata": map[string]string{"contentType": "text/plain"},
						"customMetadata": map[string]string{"who": "bob"}, "checksums": map[string]string{"md5": "abc"},
					})
					return
				}
				_, _ = w.Write([]byte(v))
			}
		case "/v1/r2/list":
			listDelim = r.URL.Query().Get("delimiter")
			listInclude = r.URL.Query().Get("include")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"objects": []any{map[string]any{
					"key": "d/1", "size": 5, "etag": "etag1", "httpEtag": `"etag1"`,
					"httpMetadata": map[string]string{"contentType": "text/plain"},
				}},
				"truncated": true, "cursor": "k", "delimitedPrefixes": []string{"d/"},
			})
		case "/v1/d1/exec":
			var req struct {
				SQL string `json:"sql"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if strings.Contains(req.SQL, "boom") {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "d1_error", "message": "no such table: t"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{
				"rows_affected": 1, "last_row_id": 42, "duration_ms": 0.3, "bookmark": "42",
			}}, "success": true})
		case "/v1/d1/batch":
			var req struct {
				Statements []struct {
					SQL    string `json:"sql"`
					Params []any  `json:"params"`
				} `json:"statements"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Statements) != 1 || len(req.Statements[0].Params) != 1 {
				http.Error(w, "bad batch", http.StatusBadRequest)
				return
			}
			blob, _ := req.Statements[0].Params[0].([]any)
			if len(blob) != 3 || blob[0] != float64(1) || blob[2] != float64(3) {
				http.Error(w, "bad blob", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{
				"rows_affected": 1, "last_row_id": 43,
			}}, "success": true})
		case "/v1/d1/query":
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{
				"columns": []string{"v"}, "rows": []any{[]any{[]int{1, 2, 3}}}, "bookmark": "42",
			}}, "success": true})
		case "/v1/d1/dump":
			w.Header().Set("content-type", "application/octet-stream")
			_, _ = w.Write([]byte("SQLite format 3\x00dump"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d %s", resp.StatusCode, body)
	}
	var got struct {
		Put            map[string]any `json:"put"`
		ConditionalPut any            `json:"conditionalPut"`
		ConditionalGet any            `json:"conditionalGet"`
		Head           map[string]any `json:"head"`
		List           struct {
			N         int            `json:"n"`
			Truncated bool           `json:"truncated"`
			Cursor    string         `json:"cursor"`
			First     map[string]any `json:"first"`
		} `json:"list"`
		ListDl struct {
			Prefixes []string `json:"prefixes"`
			HM       string   `json:"hm"`
		} `json:"listDl"`
		Got struct {
			Key      string `json:"key"`
			Size     int    `json:"size"`
			Etag     string `json:"etag"`
			HTTPEtag string `json:"httpEtag"`
			Version  string `json:"version"`
			CT       string `json:"ct"`
			Who      string `json:"who"`
			MD5      string `json:"md5"`
			Text     string `json:"text"`
			BodyUsed bool   `json:"bodyUsed"`
		} `json:"got"`
		Run struct {
			Changes   int   `json:"changes"`
			LastRowID int64 `json:"last_row_id"`
			ChangedDB bool  `json:"changed_db"`
		} `json:"run"`
		RunResults []any `json:"runResults"`
		Batch      struct {
			Changes   int   `json:"changes"`
			LastRowID int64 `json:"last_row_id"`
		} `json:"batch"`
		Raw     [][]any `json:"raw"`
		Session struct {
			Rows     int    `json:"rows"`
			Bookmark string `json:"bookmark"`
		} `json:"session"`
		DumpSize int    `json:"dumpSize"`
		Err      string `json:"err"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	if fmt.Sprint(got.Put["key"]) != "k" || fmt.Sprint(got.Put["etag"]) != "etag1" || fmt.Sprint(got.Put["httpEtag"]) != `"etag1"` {
		t.Fatalf("put = %v", got.Put)
	}
	if got.ConditionalPut != nil || got.ConditionalGet != nil {
		t.Fatalf("conditional R2 calls should return null: put=%v get=%v", got.ConditionalPut, got.ConditionalGet)
	}
	if fmt.Sprint(got.Got.Key) != "k" || fmt.Sprint(got.Got.Etag) != "etag1" || fmt.Sprint(got.Got.HTTPEtag) != `"etag1"` ||
		fmt.Sprint(got.Got.CT) != "text/plain" || fmt.Sprint(got.Got.Who) != "bob" || fmt.Sprint(got.Got.MD5) != "abc" ||
		fmt.Sprint(got.Got.Text) != "hello" {
		t.Fatalf("get body = %+v (raw %s)", got.Got, body)
	}
	if fmt.Sprint(got.Head["httpEtag"]) != `"etag1"` || fmt.Sprint(got.Head["customMetadata"]) == "" {
		t.Fatalf("head = %v", got.Head)
	}
	if got.List.N != 1 || !got.List.Truncated || got.List.Cursor != "k" || fmt.Sprint(got.List.First["httpEtag"]) != `"etag1"` {
		t.Fatalf("list = %+v", got.List)
	}
	if listDelim != "/" || listInclude != "httpMetadata" {
		t.Fatalf("list options forwarded = delimiter=%q include=%q", listDelim, listInclude)
	}
	if len(got.ListDl.Prefixes) != 1 || got.ListDl.Prefixes[0] != "d/" || got.ListDl.HM != "text/plain" {
		t.Fatalf("delimited list = %+v", got.ListDl)
	}
	if got.Run.Changes != 1 || got.Run.LastRowID != 42 || !got.Run.ChangedDB {
		t.Fatalf("d1 run meta = %+v", got.Run)
	}
	if len(got.RunResults) != 0 {
		t.Fatalf("d1 run results = %+v, want empty array", got.RunResults)
	}
	if got.Batch.Changes != 1 || got.Batch.LastRowID != 43 {
		t.Fatalf("d1 batch meta = %+v", got.Batch)
	}
	if len(got.Raw) != 2 || len(got.Raw[0]) != 1 || got.Raw[0][0] != "v" {
		t.Fatalf("d1 raw = %+v", got.Raw)
	}
	if got.Session.Rows != 1 {
		t.Fatalf("d1 session = %+v", got.Session)
	}
	if got.Session.Bookmark != "42" {
		t.Fatalf("d1 bookmark = %q", got.Session.Bookmark)
	}
	if got.DumpSize != len("SQLite format 3\x00dump") {
		t.Fatalf("d1 dump size = %d", got.DumpSize)
	}
	if got.Err != "D1_ERROR:d1_error" {
		t.Fatalf("d1 error = %q (want D1_ERROR:d1_error)", got.Err)
	}
	mu.Lock()
	defer mu.Unlock()
	if putHTTP == "" || putCustom == "" {
		t.Fatalf("put metadata headers = http=%q custom=%q", putHTTP, putCustom)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowTenantBundle = `
import { WorkflowEntrypoint } from "cloudflare:workers";
export class MyWF extends WorkflowEntrypoint {
  async run(event, step) {
    const a = await step.do("a", async () => "A:" + event.payload);
    const b = await step.do("b", async () => a + ":B");
    return b;
  }
}
export class Sleeper extends WorkflowEntrypoint {
  async run(event, step) {
    await step.sleep("n", 1);
    return "slept";
  }
}
export default { async fetch() { return new Response("tenant"); } };
`

// workflowAgentStub emulates the cell-agent workflow endpoints the wrapper calls.
type workflowAgentStub struct {
	mu       sync.Mutex
	steps    map[string]string
	finished map[string]string
	slept    map[string]int64
	events   [][]byte
	waits    map[string]int64
	attempts map[string]int
	retryAt  map[string]int64
	state    string // reported by /v1/internal/workflow/state (default running)
}

func (a *workflowAgentStub) handler(bundle string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(bundle))
		case "/v1/internal/workflow/step":
			name := r.URL.Query().Get("name")
			a.mu.Lock()
			defer a.mu.Unlock()
			if r.Method == http.MethodGet {
				v, ok := a.steps[name]
				_ = json.NewEncoder(w).Encode(map[string]any{"found": ok, "result": v})
				return
			}
			b, _ := io.ReadAll(r.Body)
			a.steps[name] = string(b)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/internal/workflow/attempt":
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.attempts == nil {
				a.attempts = map[string]int{}
			}
			name := r.URL.Query().Get("name")
			switch r.Method {
			case http.MethodGet:
				_ = json.NewEncoder(w).Encode(map[string]any{"found": a.attempts[name] > 0, "attempts": a.attempts[name], "retry_at_ms": a.retryAt[name]})
			case http.MethodPut:
				n, _ := strconv.Atoi(r.URL.Query().Get("attempts"))
				a.attempts[name] = n
				_, _ = w.Write([]byte(`{"ok":true}`))
			case http.MethodDelete:
				delete(a.attempts, name)
				delete(a.retryAt, name)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}
		case "/v1/internal/workflow/state":
			st := a.state
			if st == "" {
				st = "running"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": st})
		case "/v1/internal/workflow/event/consume":
			a.mu.Lock()
			defer a.mu.Unlock()
			if len(a.events) == 0 {
				_ = json.NewEncoder(w).Encode(map[string]any{"found": false, "event": ""})
				return
			}
			ev := a.events[0]
			a.events = a.events[1:]
			_ = json.NewEncoder(w).Encode(map[string]any{"found": true, "event": base64.StdEncoding.EncodeToString(ev)})
		case "/v1/internal/workflow/wait":
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.waits == nil {
				a.waits = map[string]int64{}
			}
			name := r.URL.Query().Get("name")
			switch r.Method {
			case http.MethodGet:
				d, ok := a.waits[name]
				_ = json.NewEncoder(w).Encode(map[string]any{"found": ok, "deadline_ms": d})
			case http.MethodPost:
				d, _ := strconv.ParseInt(r.URL.Query().Get("deadline_ms"), 10, 64)
				a.waits[name] = d
				_, _ = w.Write([]byte(`{"ok":true}`))
			case http.MethodDelete:
				delete(a.waits, name)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}
		case "/v1/internal/workflow/sleep":
			a.mu.Lock()
			q := r.URL.Query()
			name := q.Get("name")
			if q.Has("attempts") {
				if a.retryAt == nil {
					a.retryAt = map[string]int64{}
				}
				a.attempts[name], _ = strconv.Atoi(q.Get("attempts"))
				a.retryAt[name], _ = strconv.ParseInt(q.Get("wake_at_ms"), 10, 64)
			}
			a.slept[name] = 1
			a.mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/internal/workflow/finish":
			b, _ := io.ReadAll(r.Body)
			id := r.URL.Query().Get("id")
			a.mu.Lock()
			a.finished[id] = string(b)
			a.mu.Unlock()
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}
}

func runWorkflow(t *testing.T, base, class, id string, params ...string) map[string]any {
	t.Helper()
	input := "p"
	if len(params) > 0 {
		input = params[0]
	}
	payload := map[string]any{
		"namespace": "demo", "worker": "wf", "bundle_sha": "sha1",
		"workflow": "MY_WF", "class_name": class, "id": id,
		"params": base64.StdEncoding.EncodeToString([]byte(input)),
	}
	body, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost, base+"/v1/workflows/run", bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
	resp, err := noProxyClient().Do(req)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out
}

// TestUserRuntimeRunsWorkflow covers the P2 workflow engine on real workerd: the
// tenant WorkflowEntrypoint is constructed by the platform base, step.do is
// memoized through cell-agent, and the run reports completion.
func TestUserRuntimeRunsWorkflow(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	agent := &workflowAgentStub{steps: map[string]string{}, finished: map[string]string{}, slept: map[string]int64{}, attempts: map[string]int{}}
	stub := httptest.NewServer(agent.handler(workflowTenantBundle))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	out := runWorkflow(t, base, "MyWF", "i1")
	if out["status"] != "complete" {
		t.Fatalf("workflow run = %+v", out)
	}
	agent.mu.Lock()
	fin := agent.finished["i1"]
	agent.mu.Unlock()
	var decoded string
	if b, derr := base64.StdEncoding.DecodeString(fin); derr == nil {
		_ = json.Unmarshal(b, &decoded)
	}
	if decoded != "A:p:B" {
		t.Fatalf("workflow output = %q (want A:p:B)", decoded)
	}

	agent.mu.Lock()
	agent.steps = map[string]string{}
	agent.mu.Unlock()

	// A resumed step must receive the original UTF-8 input, not byte-wise mojibake.
	if out := runWorkflow(t, base, "MyWF", "unicode", `"José"`); out["status"] != "complete" {
		t.Fatalf("unicode workflow run = %+v", out)
	}
	agent.mu.Lock()
	unicodeOutput := agent.finished["unicode"]
	agent.mu.Unlock()
	unicodeBytes, err := base64.StdEncoding.DecodeString(unicodeOutput)
	if err != nil || string(unicodeBytes) != `"A:José:B"` {
		t.Fatalf("unicode output = %q, decode err=%v", unicodeBytes, err)
	}

	// First sleep attempt parks; re-dispatch after the memoized wake resumes.
	if out := runWorkflow(t, base, "Sleeper", "s1"); out["status"] != "sleeping" {
		t.Fatalf("first sleeper run = %+v", out)
	}
	agent.mu.Lock()
	slept := len(agent.slept) > 0
	agent.mu.Unlock()
	if !slept {
		t.Fatal("sleep endpoint not called")
	}
	time.Sleep(10 * time.Millisecond)
	if out := runWorkflow(t, base, "Sleeper", "s1"); out["status"] != "complete" {
		t.Fatalf("resumed sleeper run = %+v", out)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

func atoiSafe(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

const multiBindingTenant = `
export default {
  async fetch(req, env) {
    const rows = (await env.DB.prepare("SELECT 1").bind(7).all()).results;
    const put = await env.BUCKET.put("k", "hello");
    const got = await env.BUCKET.get("k");
    const q = await env.QUEUE.send({ n: 1 });
    const v8 = await env.QUEUE.send({ n: 2 }, { contentType: "v8" });
    const batch = await env.QUEUE.sendBatch([{ body: "b1" }, { body: { n: 3 }, contentType: "json" }]);
    const up = await env.BUCKET.createMultipartUpload("big");
    const p1 = await up.uploadPart(1, "part-a|");
    const p2 = await up.uploadPart(2, "part-b");
    const done = await up.complete([p1, p2]);
    const big = await env.BUCKET.get("big");
    const hd = env.HYPERDRIVE.host + ":" + env.HYPERDRIVE.port + "/" + env.HYPERDRIVE.database + "/" + env.HYPERDRIVE.user;
    // D1 sessions must fail loudly (ADR-153).
    let sess = "no-error";
    try { await env.DB.withSession("first-primary"); } catch (e) { sess = String((e && e.message) || e); }
    return Response.json({ rows, put: put.size, got: await got.text(), q: q.id, v8: v8.id, batch: batch.ids, mp: await big.text(), mpsize: done.size, hd, sess });
  },
};
`

// TestUserRuntimePublicLoaderD1R2Queue covers ADR-090 Phase 1 on the fetch path:
// D1/R2/Queue bindings are entrypoint stubs in the loaded env and work natively.
// serveProjection answers the loader's routing endpoints from a test projection
// (ADR-115): the full projection, the per-host pointer view, and the immutable
// per-version worker env. It mirrors the control-plane JSON shapes so the
// loader's host/worker reads can be exercised without a control store.
func serveProjection(proj map[string]any, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("content-type", "application/json")
	apps, _ := proj["apps"].([]any)
	asList := func(v any) []any { l, _ := v.([]any); return l }
	etag := func(body []byte) string {
		sum := sha256.Sum256(body)
		return `"` + hex.EncodeToString(sum[:8]) + `"`
	}
	writeBody := func(status int, v any) {
		body, _ := json.Marshal(v)
		w.Header().Set("etag", etag(body))
		if r.Header.Get("if-none-match") == w.Header().Get("etag") {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}
	switch r.URL.Path {
	case "/v1/control/routes":
		writeBody(http.StatusOK, proj)
		return
	case "/v1/control/host":
		host := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("host")))
		if i := strings.LastIndex(host, ":"); i > 0 {
			host = host[:i]
		}
		routes := []any{}
		workers := map[string]any{}
		for _, a := range apps {
			app, _ := a.(map[string]any)
			ns, _ := app["namespace"].(string)
			for _, x := range asList(app["routes"]) {
				rt, _ := x.(map[string]any)
				h, _ := rt["host"].(string)
				if strings.ToLower(h) != host {
					continue
				}
				wrk, _ := rt["worker"].(string)
				routes = append(routes, map[string]any{"ns": ns, "path": rt["path"], "worker": wrk})
				key := ns + "/" + wrk
				if _, ok := workers[key]; ok {
					continue
				}
				for _, y := range asList(app["workers"]) {
					ww, _ := y.(map[string]any)
					if ww["worker"] != wrk {
						continue
					}
					v, _ := ww["version"].(map[string]any)
					workers[key] = map[string]any{"active": ww["active"], "version": v["number"], "bundle_sha": v["bundle_sha"], "assets_sha": v["assets_sha"]}
				}
			}
		}
		status := http.StatusOK
		if len(routes) == 0 {
			status = http.StatusNotFound
		}
		writeBody(status, map[string]any{"host": host, "routes": routes, "workers": workers})
		return
	case "/v1/control/worker":
		ns := r.URL.Query().Get("ns")
		worker := r.URL.Query().Get("worker")
		for _, a := range apps {
			app, _ := a.(map[string]any)
			if app["namespace"] != ns {
				continue
			}
			for _, y := range asList(app["workers"]) {
				ww, _ := y.(map[string]any)
				if ww["worker"] != worker {
					continue
				}
				v, _ := ww["version"].(map[string]any)
				out := map[string]any{
					"ns": ns, "worker": worker, "version": v["number"],
					"class_storage": ww["class_storage"], "deleted_classes": ww["deleted_classes"],
				}
				for k, val := range v {
					out[k] = val
				}
				out["version"] = v["number"]
				writeBody(http.StatusOK, out)
				return
			}
		}
		writeBody(http.StatusNotFound, map[string]any{"error": "worker_not_found"})
	}
}

func TestUserRuntimePublicLoaderD1R2Queue(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaMulti",
			"bindings": []any{
				map[string]any{"type": "d1", "name": "DB", "id": "acme/db"},
				map[string]any{"type": "r2", "name": "BUCKET", "id": "acme/bucket"},
				map[string]any{"type": "queue", "name": "QUEUE", "id": "acme/queue"},
				map[string]any{"type": "hyperdrive", "name": "HYPERDRIVE", "id": "postgres://u:p@db.example.com:5432/appdb"},
			},
		}}},
	}}}
	var r2Mu sync.Mutex
	r2 := map[string]string{}
	var queueMu sync.Mutex
	var queueSends []string
	var queueContexts []string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(multiBindingTenant))
		case "/v1/d1/query":
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{"columns": []string{"a"}, "rows": []any{[]any{1}}, "rows_affected": 0, "duration_ms": 0}}})
		case "/v1/r2/object":
			key := r.URL.Query().Get("key")
			r2Mu.Lock()
			defer r2Mu.Unlock()
			if r.Method == http.MethodPut {
				b, _ := io.ReadAll(r.Body)
				r2[key] = string(b)
				_ = json.NewEncoder(w).Encode(map[string]any{"etag": "e1", "size": len(b)})
				return
			}
			v, ok := r2[key]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(v))
		case "/v1/r2/multipart/create":
			_ = json.NewEncoder(w).Encode(map[string]any{"upload_id": "u1"})
		case "/v1/r2/multipart/part":
			r2Mu.Lock()
			defer r2Mu.Unlock()
			b, _ := io.ReadAll(r.Body)
			part := r.URL.Query().Get("part_number")
			r2["part/"+part] = string(b)
			_ = json.NewEncoder(w).Encode(map[string]any{"part_number": atoiSafe(part), "etag": "e" + part})
		case "/v1/r2/multipart/complete":
			var req struct {
				Parts []struct {
					PartNumber int    `json:"part_number"`
					ETag       string `json:"etag"`
				} `json:"parts"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			sort.Slice(req.Parts, func(i, j int) bool { return req.Parts[i].PartNumber < req.Parts[j].PartNumber })
			var sb strings.Builder
			r2Mu.Lock()
			for _, p := range req.Parts {
				sb.WriteString(r2[fmt.Sprintf("part/%d", p.PartNumber)])
			}
			r2[r.URL.Query().Get("key")] = sb.String()
			r2Mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"etag": "e", "size": sb.Len(), "key": r.URL.Query().Get("key")})
		case "/v1/r2/multipart":
			r2Mu.Lock()
			delete(r2, "part/1")
			delete(r2, "part/2")
			r2Mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/v1/queue/send":
			b, _ := io.ReadAll(r.Body)
			queueMu.Lock()
			queueSends = append(queueSends, r.Header.Get("x-cellhive-queue-content-type")+":"+string(b))
			queueContexts = append(queueContexts, r.Header.Get("x-request-id")+"|"+r.Header.Get("traceparent"))
			queueMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "m1"})
		case "/v1/queue/send-batch":
			var in struct {
				Messages []any `json:"messages"`
			}
			_ = json.NewDecoder(r.Body).Decode(&in)
			queueMu.Lock()
			queueContexts = append(queueContexts, r.Header.Get("x-request-id")+"|"+r.Header.Get("traceparent"))
			queueMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ids": []string{"b1", "b2"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d body=%q", resp.StatusCode, body)
	}
	if body != `{"rows":[{"a":1}],"put":5,"got":"hello","q":"m1","v8":"m1","batch":["b1","b2"],"mp":"part-a|part-b","mpsize":13,"hd":"db.example.com:5432/appdb/u","sess":"no-error"}` {
		t.Fatalf("multi-binding response = %q", body)
	}
	queueMu.Lock()
	gotQueueSends := append([]string(nil), queueSends...)
	gotQueueContexts := append([]string(nil), queueContexts...)
	queueMu.Unlock()
	if len(gotQueueSends) != 2 || gotQueueSends[0] != `json:{"n":1}` || !strings.HasPrefix(gotQueueSends[1], "v8:{\"__cellhive_v8\":") {
		t.Fatalf("queue sends = %q; expected json and v8 envelopes", gotQueueSends)
	}
	if len(gotQueueContexts) != 3 || gotQueueContexts[0] != gotQueueContexts[1] || gotQueueContexts[1] != gotQueueContexts[2] || !strings.Contains(gotQueueContexts[0], "|00-") || strings.HasPrefix(gotQueueContexts[0], "|") {
		t.Fatalf("queue producer context was lost across isolate: %q", gotQueueContexts)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const serviceCallerBundle = `
export default {
  async fetch(req, env) {
    const r = await env.SVC.fetch("http://svc/", { method: "POST", body: "hi" });
    return new Response("svc:" + (await r.text()));
  },
};
`

const serviceTargetBundle = `
export default {
  async fetch(req) {
    return new Response("from-B:" + (await req.text()));
  },
};
`

// TestUserRuntimeServiceBinding covers ADR-090: env.SVC.fetch() reaches another
// worker's fetch handler via cell-agent (service.fetch) and user-runtime dispatch.
func TestUserRuntimeServiceBinding(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{
			map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaA",
				"bindings": []any{map[string]any{"type": "service", "name": "SVC", "id": "api"}},
			}},
			map[string]any{"worker": "api", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaB",
			}},
		},
	}}}

	var internalPort, publicPort int
	var httpFetches atomic.Int64
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaB" {
				_, _ = w.Write([]byte(serviceTargetBundle))
			} else {
				_, _ = w.Write([]byte(serviceCallerBundle))
			}
		case "/v1/service/fetch":
			httpFetches.Add(1)
			// Mimic cell-agent: resolve target, forward to user-runtime internal.
			raw, _ := io.ReadAll(r.Body)
			payload, _ := json.Marshal(map[string]any{
				"namespace": "acme", "worker": r.URL.Query().Get("worker"), "bundle_sha": "shaB",
				"method": r.Header.Get("x-cellhive-req-method"), "url": r.Header.Get("x-cellhive-req-url"),
				"content_type": r.Header.Get("x-cellhive-req-content-type"),
				"body":         base64.StdEncoding.EncodeToString(raw),
				"bindings":     map[string]any{}, "vars": map[string]any{},
			})
			req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/v1/services/fetch", internalPort), bytes.NewReader(payload))
			req.Header.Set("content-type", "application/json")
			req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
			resp, err := noProxyClient().Do(req)
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("content-type", resp.Header.Get("content-type"))
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort = freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "svc:from-B:hi" {
		t.Fatalf("service binding = %d %q (want svc:from-B:hi)", resp.StatusCode, body)
	}
	if n := httpFetches.Load(); n != 0 {
		t.Fatalf("HTTP /v1/service/fetch was called %d times; fetch should be native", n)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const serviceRpcCallerBundle = `
export default {
  async fetch(req, env) {
    const r = await env.SVC.greet("bob");
    return new Response("rpc:" + r);
  },
};
`

const serviceRpcTargetBundle = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Api extends WorkerEntrypoint {
  async greet(name) { return "hi-" + name; }
}
export default { async fetch() { return new Response("B-default"); } };
`

// TestUserRuntimeServiceBindingRPC covers ADR-090 service binding RPC: env.SVC
// proxies unknown methods to the target worker's named entrypoint.
func TestUserRuntimeServiceBindingRPC(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{
			map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaA2",
				"bindings": []any{map[string]any{"type": "service", "name": "SVC", "id": "api", "entrypoint": "Api"}},
			}},
			map[string]any{"worker": "api", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaB2",
			}},
		},
	}}}
	var internalPort, publicPort int
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaB2" {
				_, _ = w.Write([]byte(serviceRpcTargetBundle))
			} else {
				_, _ = w.Write([]byte(serviceRpcCallerBundle))
			}
		case "/v1/service/run":
			var in map[string]any
			_ = json.NewDecoder(r.Body).Decode(&in)
			in["namespace"] = "acme"
			in["worker"] = r.URL.Query().Get("worker")
			in["bundle_sha"] = "shaB2"
			in["bindings"] = map[string]any{}
			in["vars"] = map[string]any{}
			payload, _ := json.Marshal(in)
			req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/v1/services/run", internalPort), bytes.NewReader(payload))
			req.Header.Set("content-type", "application/json")
			req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
			resp, err := noProxyClient().Do(req)
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort = freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "rpc:hi-bob" {
		t.Fatalf("service RPC = %d %q (want rpc:hi-bob)", resp.StatusCode, body)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowLifecycleBundle = `
import { WorkflowEntrypoint } from "cloudflare:workers";
export class W extends WorkflowEntrypoint { async run(e, s) { return "x"; } }
export default {
  async fetch(req, env) {
    const created = await env.WF.create({ params: { n: 1 }, locationHint: "enam" });
    const batch = await env.WF.createBatch([{ id: "b1", params: { n: 2 } }, { id: "b2", params: { n: 3 } }]);
    const inst = await env.WF.get(created.id);
    const st = await inst.status();
    await inst.pause();
    const st2 = await inst.status();
    return new Response("wf:" + st.status + "/" + st2.status + "/" + batch.map((item) => item.id).join(",") + "/" + st.output);
  },
};
`

// TestUserRuntimeWorkflowLifecycleFacade covers the CF-shaped workflow instance
// facade (create/get/status/pause) on real workerd.
func TestUserRuntimeWorkflowLifecycleFacade(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	status := "sleeping"
	var createMu sync.Mutex
	var createBody string
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaWL",
			"bindings": []any{map[string]any{"type": "workflow", "name": "WF", "id": "my-wf", "class_name": "W"}},
		}}},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(workflowLifecycleBundle))
		case "/v1/internal/workflow/finish":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/workflow/create":
			b, _ := io.ReadAll(r.Body)
			createMu.Lock()
			createBody = string(b)
			createMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "w1", "status": "queued"})
		case "/v1/workflow/create-batch":
			_ = json.NewEncoder(w).Encode(map[string]any{"instances": []any{map[string]any{"id": "b1"}, map[string]any{"id": "b2"}}})
		case "/v1/workflow/get":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "w1", "status": status, "output": base64.StdEncoding.EncodeToString([]byte(`"José"`))})
		case "/v1/workflow/pause":
			status = "paused"
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Route the tenant fetch: the stub projection must map app.test -> web.
	// (This test drives the internal dispatch path via a direct workflow binding
	// in the loaded env, so use the public loader with a route.)
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "wf:waiting/paused/b1,b2/José" {
		t.Fatalf("workflow lifecycle/batch/output = %d %q (want wf:waiting/paused/b1,b2/José)", resp.StatusCode, body)
	}
	createMu.Lock()
	gotCreateBody := createBody
	createMu.Unlock()
	if gotCreateBody != `{"n":1}` {
		t.Fatalf("workflow create body = %q; locationHint must be documented as ignored", gotCreateBody)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowRetryBundle = `
import { WorkflowEntrypoint } from "cloudflare:workers";
let attempts = 0;
export class W extends WorkflowEntrypoint {
  async run(e, step) {
    const v = await step.do("flaky", { retries: { limit: 3, delay: 0 } }, async () => {
      attempts++;
      if (attempts < 3) throw new Error("transient");
      return "ok:" + attempts;
    });
    return v;
  }
}
export default { async fetch() { return new Response("t"); } };
`

// TestUserRuntimeWorkflowStepRetries covers step.do retry/backoff: a step that
// fails twice succeeds on the third attempt within the retry limit.
func TestUserRuntimeWorkflowStepRetries(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	agent := &workflowAgentStub{steps: map[string]string{}, finished: map[string]string{}, slept: map[string]int64{}, attempts: map[string]int{}}
	stub := httptest.NewServer(agent.handler(workflowRetryBundle))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Durable retries park between attempts; drive re-dispatches until complete.
	out := runWorkflow(t, base, "W", "r1")
	for i := 0; i < 5 && out["status"] == "sleeping"; i++ {
		out = runWorkflow(t, base, "W", "r1")
	}
	if out["status"] != "complete" {
		t.Fatalf("retry run = %+v", out)
	}
	agent.mu.Lock()
	fin := agent.finished["r1"]
	agent.mu.Unlock()
	var decoded string
	if b, derr := base64.StdEncoding.DecodeString(fin); derr == nil {
		_ = json.Unmarshal(b, &decoded)
	}
	if decoded != "ok:3" {
		t.Fatalf("retry output = %q (want ok:3)", decoded)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowWaitBundle = `
import { WorkflowEntrypoint } from "cloudflare:workers";
export class W extends WorkflowEntrypoint {
  async run(e, step) {
    const ev = await step.waitForEvent("go", { type: "go" });
    return "got:" + (ev ? ev.payload : "timeout");
  }
}
export default { async fetch() { return new Response("t"); } };
`

// TestUserRuntimeWorkflowWaitForEvent covers step.waitForEvent: the run parks,
// an event is delivered, and the re-dispatched run resumes with the payload.
func TestUserRuntimeWorkflowWaitForEvent(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	agent := &workflowAgentStub{steps: map[string]string{}, finished: map[string]string{}, slept: map[string]int64{}, waits: map[string]int64{}}
	stub := httptest.NewServer(agent.handler(workflowWaitBundle))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if out := runWorkflow(t, base, "W", "e1"); out["status"] != "sleeping" {
		t.Fatalf("first run = %+v (want sleeping)", out)
	}
	// Deliver an event, then re-dispatch.
	agent.mu.Lock()
	agent.events = append(agent.events, []byte(`{"type":"go","payload":"E"}`))
	agent.mu.Unlock()
	if out := runWorkflow(t, base, "W", "e1"); out["status"] != "complete" {
		t.Fatalf("resumed run = %+v (want complete)", out)
	}
	agent.mu.Lock()
	fin := agent.finished["e1"]
	agent.mu.Unlock()
	var decoded string
	if b, derr := base64.StdEncoding.DecodeString(fin); derr == nil {
		_ = json.Unmarshal(b, &decoded)
	}
	if decoded != "got:E" {
		t.Fatalf("waitForEvent output = %q (want got:E)", decoded)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowStepOnceBundle = `
import { WorkflowEntrypoint } from "cloudflare:workers";
export class W extends WorkflowEntrypoint {
  async run(e, step) {
    const a = await step.do("a", async () => "A");
    return a;
  }
}
export default { async fetch() { return new Response("t"); } };
`

// TestUserRuntimeWorkflowCooperativePause covers cooperative interruption: when
// the instance is paused, the run stops at the step boundary without executing
// steps or finishing.
func TestUserRuntimeWorkflowCooperativePause(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	agent := &workflowAgentStub{steps: map[string]string{}, finished: map[string]string{}, slept: map[string]int64{}, waits: map[string]int64{}, state: "paused"}
	stub := httptest.NewServer(agent.handler(workflowStepOnceBundle))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	out := runWorkflow(t, base, "W", "p1")
	if out["status"] != "stopped" {
		t.Fatalf("paused run = %+v (want stopped)", out)
	}
	agent.mu.Lock()
	steps := len(agent.steps)
	finished := len(agent.finished)
	agent.mu.Unlock()
	if steps != 0 || finished != 0 {
		t.Fatalf("paused run executed steps=%d finished=%d (want 0/0)", steps, finished)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const workflowNonRetryableBundle = `
import { WorkflowEntrypoint, NonRetryableError } from "cloudflare:workers";
let attempts = 0;
export class W extends WorkflowEntrypoint {
  async run(e, step) {
    return await step.do("boom", { retries: { limit: 5, delay: 0 } }, async () => {
      attempts++;
      throw new NonRetryableError("fatal");
    });
  }
  static attempts() { return attempts; }
}
export default { async fetch() { return new Response("t"); } };
`

// TestUserRuntimeWorkflowNonRetryable covers NonRetryableError: the step fails
// immediately (no retries) and the instance errors.
func TestUserRuntimeWorkflowNonRetryable(t *testing.T) {
	t.Run("single module", func(t *testing.T) {
		testUserRuntimeWorkflowNonRetryable(t, workflowNonRetryableBundle)
	})
	t.Run("multipart", func(t *testing.T) {
		chunk := strings.Replace(workflowNonRetryableBundle,
			`import { WorkflowEntrypoint, NonRetryableError } from "cloudflare:workers";`,
			`import { WorkflowEntrypoint } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";`, 1)
		payload, err := json.Marshal(map[string]any{
			"main": "worker.js",
			"modules": map[string]string{
				"worker.js":          `export { W, default } from "./chunks/workflow.js";`,
				"chunks/workflow.js": chunk,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		testUserRuntimeWorkflowNonRetryable(t, "// cellhive multipart bundle v1\n"+string(payload))
	})
}

func testUserRuntimeWorkflowNonRetryable(t *testing.T, bundle string) {
	t.Helper()
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	agent := &workflowAgentStub{steps: map[string]string{}, finished: map[string]string{}, slept: map[string]int64{}, waits: map[string]int64{}}
	stub := httptest.NewServer(agent.handler(bundle))
	defer stub.Close()
	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	base := fmt.Sprintf("http://127.0.0.1:%d", internalPort)
	client := noProxyClient()
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("runtime not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	out := runWorkflow(t, base, "W", "nr1")
	if out["status"] != "errored" || out["error"] != "fatal" {
		t.Fatalf("nonretryable run = %+v (want errored with fatal)", out)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const aiTenantBundle = `
export default {
  async fetch(req, env) {
    const out = await env.AI.run("my-model", { messages: [{ role: "user", content: "ping" }] });
    return new Response("ai:" + out.response);
  },
};
`

// TestUserRuntimeAIBinding covers the BYO AI binding: env.AI.run proxies to the
// configured OpenAI-compatible endpoint.
func TestUserRuntimeAIBinding(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaAI",
			"bindings": []any{map[string]any{"type": "ai", "name": "AI"}},
		}}},
	}}}
	var gotAuth, gotBody string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		gotAuth = r.Header.Get("authorization")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "my-model", "usage": map[string]any{},
			"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": "pong"}}},
		})
	}))
	defer provider.Close()
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(aiTenantBundle))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		AIURL: provider.URL, AIKey: "secret-key",
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "ai:pong" {
		t.Fatalf("ai binding = %d %q (want ai:pong)", resp.StatusCode, body)
	}
	if gotAuth != "Bearer secret-key" {
		t.Fatalf("provider auth = %q", gotAuth)
	}
	if !strings.Contains(gotBody, `"content":"ping"`) {
		t.Fatalf("provider body = %q", gotBody)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const logTailBundle = `
export default {
  async fetch(req, env) {
    console.log("native-tail-marker", { n: 1 });
    console.warn("warned");
    throw new Error("tail-boom");
  },
};
`

// TestUserRuntimeCapturesConsoleWithNativeTail verifies that the trusted host
// attaches a native Tail Fetcher to a dynamically loaded tenant. The tenant
// request succeeds and its structured console arguments reach the platform
// endpoint under the host-bound namespace and worker identity. Tail capture is
// subscription-driven (ADR-238); this stub has no log-capture endpoint, so the
// loader keeps the legacy all-on fallback and every worker is observed.
func TestUserRuntimeCapturesConsoleWithNativeTail(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes": []any{
			map[string]any{"host": "app.test", "path": "/on", "worker": "web"},
			map[string]any{"host": "app.test", "path": "/off", "worker": "quiet"},
		},
		"workers": []any{
			map[string]any{"worker": "web", "active": 1, "version": map[string]any{"number": 1, "bundle_sha": "shaLog"}},
			map[string]any{"worker": "quiet", "active": 1, "version": map[string]any{"number": 1, "bundle_sha": "shaLog"}},
		},
	}}}
	var mu sync.Mutex
	var logRequests []struct {
		Namespace string
		Worker    string
		Token     string
		Events    []map[string]any
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(logTailBundle))
		case "/v1/internal/logs":
			http.Error(w, "runtime Tail must not push per invocation", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), LogToken: testJWTKey("log"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	var tailSince uint64
	collect := func() error {
		req, _ := http.NewRequest(http.MethodGet, public+"/v1/internal/logs/events?ns=acme&worker=web&since="+strconv.FormatUint(tailSince, 10), nil)
		req.Header.Set("Authorization", testJWTAuthorization("log"))
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("Tail query status %d", res.StatusCode)
		}
		var page struct {
			Events []struct {
				Seq   uint64         `json:"seq"`
				Event map[string]any `json:"event"`
			} `json:"events"`
		}
		if err := json.NewDecoder(res.Body).Decode(&page); err != nil {
			return err
		}
		if len(page.Events) == 0 {
			return nil
		}
		events := make([]map[string]any, 0, len(page.Events))
		for _, item := range page.Events {
			tailSince = item.Seq
			events = append(events, item.Event)
		}
		mu.Lock()
		logRequests = append(logRequests, struct {
			Namespace, Worker, Token string
			Events                   []map[string]any
		}{"acme", "web", req.Header.Get("Authorization"), events})
		mu.Unlock()
		return nil
	}
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	request, _ := http.NewRequest(http.MethodGet, public+"/on", nil)
	request.Host = "app.test"
	request.Header.Set("x-request-id", "caller-request-7")
	request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	resp, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)
	if resp.StatusCode != 500 || !strings.Contains(body, "tail-boom") {
		t.Fatalf("fetch = %d %q, want tenant exception response", resp.StatusCode, body)
	}
	deadline = time.Now().Add(5 * time.Second)
	var got []struct {
		Namespace string
		Worker    string
		Token     string
		Events    []map[string]any
	}
	for {
		if err := collect(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		got = append(got[:0], logRequests...)
		mu.Unlock()
		if len(got) > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(got) != 1 {
		t.Fatalf("platform log requests = %d, want 1", len(got))
	}
	if got[0].Namespace != "acme" || got[0].Worker != "web" {
		t.Fatalf("tail identity = %s/%s, want acme/web", got[0].Namespace, got[0].Worker)
	}
	if verifyTestJWTAuthorization(got[0].Token, "log") != nil {
		t.Fatalf("tail token = %q, want log-role token", got[0].Token)
	}
	if len(got[0].Events) != 1 {
		t.Fatalf("tail events = %#v", got[0].Events)
	}
	event := got[0].Events[0]
	if event["outcome"] != "exception" || event["event_type"] != "fetch" {
		t.Fatalf("tail outcome/type = %#v", event)
	}
	if event["requestId"] != "caller-request-7" {
		t.Fatalf("caller request ID was not preserved: %#v", event["requestId"])
	}
	if event["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("caller traceparent was not preserved in Tail: %#v", event["traceparent"])
	}
	logs, ok := event["logs"].([]any)
	if !ok || len(logs) != 2 || logs[0].(map[string]any)["level"] != "log" || logs[1].(map[string]any)["level"] != "warn" {
		t.Fatalf("tail logs = %#v", event["logs"])
	}
	args, ok := logs[0].(map[string]any)["message"].([]any)
	if !ok || len(args) != 2 || args[0] != "native-tail-marker" {
		t.Fatalf("tail raw message args = %#v", logs[0])
	}
	exceptions, ok := event["exceptions"].([]any)
	if !ok || len(exceptions) != 1 || !strings.Contains(exceptions[0].(map[string]any)["message"].(string), "tail-boom") {
		t.Fatalf("tail exceptions = %#v", event["exceptions"])
	}
	if version, ok := event["scriptVersion"].(map[string]any); !ok || version["id"] == "" {
		t.Fatalf("tail version = %#v", event["scriptVersion"])
	}
	resp, body = fetchHost(t, client, public, "/on")
	if resp.StatusCode != 500 || !strings.Contains(body, "tail-boom") {
		t.Fatalf("generated-ID fetch = %d %q", resp.StatusCode, body)
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		if err := collect(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		count := len(logRequests)
		if count >= 2 {
			generated := logRequests[1].Events[0]["requestId"]
			mu.Unlock()
			if id, ok := generated.(string); !ok || id == "" || id == "caller-request-7" {
				t.Fatalf("generated request ID = %#v", generated)
			}
			break
		}
		mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("generated-ID Tail event missing")
		}
		time.Sleep(20 * time.Millisecond)
	}
	resp, body = fetchHost(t, client, public, "/off")
	if resp.StatusCode != 500 || !strings.Contains(body, "tail-boom") {
		t.Fatalf("quiet fetch = %d %q, want tenant exception response", resp.StatusCode, body)
	}
	// Tail capture is subscription-driven (ADR-238); this stub has no
	// log-capture endpoint, so the loader keeps the legacy all-on fallback and
	// the second worker is observed too. Its events land in its own ring.
	mu.Lock()
	webLogs := len(logRequests)
	mu.Unlock()
	if webLogs != 2 {
		t.Fatalf("web tail captures = %d, want 2", webLogs)
	}
	var quietSince uint64
	quietEvents := 0
	quietDeadline := time.Now().Add(5 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodGet, public+"/v1/internal/logs/events?ns=acme&worker=quiet&since="+strconv.FormatUint(quietSince, 10), nil)
		req.Header.Set("Authorization", testJWTAuthorization("log"))
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			Events []struct {
				Seq uint64 `json:"seq"`
			} `json:"events"`
		}
		if err := json.NewDecoder(res.Body).Decode(&page); err != nil {
			res.Body.Close()
			t.Fatal(err)
		}
		res.Body.Close()
		for _, item := range page.Events {
			quietSince = item.Seq
			quietEvents++
		}
		if quietEvents > 0 || time.Now().After(quietDeadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if quietEvents == 0 {
		t.Fatal("second worker was not captured despite no version-level deny")
	}
	// Concurrent native Tail invocations must retain every request identity while
	// sharing the trusted ingest transport across more than one event.
	const concurrent = 64
	var concurrentWG sync.WaitGroup
	requestErrors := make(chan error, concurrent)
	for i := range concurrent {
		concurrentWG.Add(1)
		go func() {
			defer concurrentWG.Done()
			req, err := http.NewRequest(http.MethodGet, public+"/on", nil)
			if err != nil {
				requestErrors <- err
				return
			}
			req.Host = "app.test"
			req.Header.Set("x-request-id", fmt.Sprintf("batch-%d", i))
			res, err := client.Do(req)
			if err != nil {
				requestErrors <- err
				return
			}
			_, _ = io.Copy(io.Discard, res.Body)
			res.Body.Close()
			if res.StatusCode != http.StatusInternalServerError {
				requestErrors <- fmt.Errorf("batch request %d: status %d", i, res.StatusCode)
			}
		}()
	}
	concurrentWG.Wait()
	close(requestErrors)
	for err := range requestErrors {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		if err := collect(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		seen := make(map[string]bool)
		maxBatch := 0
		for _, call := range logRequests {
			if call.Worker != "web" {
				continue
			}
			if len(call.Events) > maxBatch {
				maxBatch = len(call.Events)
			}
			for _, event := range call.Events {
				if id, ok := event["requestId"].(string); ok && strings.HasPrefix(id, "batch-") {
					if seen[id] {
						t.Errorf("duplicate Tail request ID %q", id)
					}
					seen[id] = true
				}
			}
		}
		mu.Unlock()
		if len(seen) == concurrent {
			if maxBatch <= 1 {
				t.Error("native Tail events were not batched")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("native Tail retained %d/%d concurrent request IDs", len(seen), concurrent)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

func TestUserRuntimeCanDisableNativeTailCapture(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaNoTail",
		}}},
	}}}
	var logRequests atomic.Int64
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(`export default { fetch() { console.log("not-captured"); return new Response("ok"); } };`))
		case "/v1/internal/logs":
			logRequests.Add(1)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), LogToken: testJWTKey("log"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort, DisableTenantLogs: true,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatal(err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != http.StatusOK || body != "ok" {
		t.Fatalf("fetch = %d %q", resp.StatusCode, body)
	}
	time.Sleep(200 * time.Millisecond)
	if got := logRequests.Load(); got != 0 {
		t.Fatalf("log requests = %d, want 0 when native tail capture is disabled", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const kvTTLBundle = `
export default {
  async fetch(req, env) {
    await env.KV.put("k", "v", { expirationTtl: 60, metadata: { tag: "x" } });
    const m = await env.KV.getWithMetadata("k");
    const object = await env.KV.get("json", { type: "json", cacheTtl: 60 });
    const objectWithMetadata = await env.KV.getWithMetadata("json", { type: "json" });
    const bytes = await env.KV.get("json", { type: "arrayBuffer" });
    const l = await env.KV.list({ includeMetadata: true });
    return Response.json({ v: m.value, tag: m.metadata && m.metadata.tag, object, objectWithMetadata, byteLength: bytes.byteLength, keys: l.keys });
  },
};
`

// TestUserRuntimeKVTTLAndMetadata exercises the tenant KV facade (ADR-098):
// env.KV.put options (expirationTtl, metadata), getWithMetadata, and list with
// metadata, through a real workerd run.
func TestUserRuntimeKVTTLAndMetadata(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaKV",
			"bindings": []any{map[string]any{"type": "kv", "name": "KV", "id": "sessions"}},
		}}},
	}}}

	metaB64 := base64.StdEncoding.EncodeToString([]byte(`{"tag":"x"}`))
	var mu sync.Mutex
	var putQuery string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(kvTTLBundle))
		case "/v1/kv/put":
			mu.Lock()
			putQuery = r.URL.RawQuery
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/v1/kv/get":
			w.Header().Set("x-cellhive-kv-metadata", metaB64)
			if r.URL.Query().Get("key") == "json" {
				_, _ = w.Write([]byte(`{"ok":true}`))
			} else {
				_, _ = w.Write([]byte("v"))
			}
		case "/v1/kv/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys":          []any{map[string]any{"name": "k", "expiration": 123, "metadata": metaB64}},
				"list_complete": true, "cursor": "",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d body=%q", resp.StatusCode, body)
	}
	want := `{"v":"v","tag":"x","object":{"ok":true},"objectWithMetadata":{"value":{"ok":true},"metadata":{"tag":"x"}},"byteLength":11,"keys":[{"name":"k","expiration":123,"metadata":{"tag":"x"}}]}`
	if body != want {
		t.Fatalf("kv response = %q, want %q", body, want)
	}
	mu.Lock()
	q := putQuery
	mu.Unlock()
	if !strings.Contains(q, "expiration_ttl=60") {
		t.Fatalf("put query %q missing expiration_ttl=60", q)
	}
	if !strings.Contains(q, "metadata="+url.QueryEscape(metaB64)) {
		t.Fatalf("put query %q missing metadata=%s", q, url.QueryEscape(metaB64))
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const kvPutStreamBundle = `
export default {
  async fetch(req, env) {
    const stream = new ReadableStream({
      start(c) {
        c.enqueue(new TextEncoder().encode("streamed-body"));
        c.close();
      },
    });
    await env.KV.put("stream", stream);
    await env.KV.put("bytes", new Uint8Array([104, 105]));
    const s = await env.KV.get("stream");
    const b = await env.KV.get("bytes");
    return new Response(s + "|" + b);
  },
};
`

// TestUserRuntimeKVPutStreamAndBytes covers the Cloudflare KV put value types
// (ReadableStream / ArrayBufferView). Regression: a non-string value used to be
// JSON.stringify'd, so celld's `env.VALUES.put(key, request.body)` stored the
// literal "{}" instead of the request bytes.
func TestUserRuntimeKVPutStreamAndBytes(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaKVStream",
			"bindings": []any{map[string]any{"type": "kv", "name": "KV", "id": "values"}},
		}}},
	}}}

	var mu sync.Mutex
	stored := map[string]string{}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(kvPutStreamBundle))
		case "/v1/kv/put":
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			stored[r.URL.Query().Get("key")] = string(b)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/v1/kv/get":
			mu.Lock()
			v, ok := stored[r.URL.Query().Get("key")]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(v))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d body=%q", resp.StatusCode, body)
	}
	if body != "streamed-body|hi" {
		t.Fatalf("kv response = %q, want %q (stream/bytes were not stored verbatim)", body, "streamed-body|hi")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const serviceNativeCallerBundle = `
import { RpcTarget } from "cloudflare:workers";
class Box extends RpcTarget {
  constructor(v) { super(); this.v = v; }
  get() { return this.v; }
}
export default {
  async fetch(req, env) {
    const hi = await env.SVC.greet("bob");
    const boxed = await env.SVC.unbox(new Box(41));
    return new Response("rpc:" + hi + ":" + boxed);
  },
};
`

const serviceNativeTargetBundle = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Api extends WorkerEntrypoint {
  async greet(name) { return "hi-" + name + "-" + this.env.TOKEN; }
  async unbox(box) { return (await box.get()) + 1; }
}
export default { async fetch() { return new Response("B-default"); } };
`

// TestUserRuntimeServiceBindingNativeRPC covers ADR-102: with the local service
// loader injected, env.SVC.<method>() is a native, same-instance JSRPC call.
// The RpcTarget round trip (passing a Box capability) can only work over native
// RPC, and the HTTP /v1/service/run path must not be touched.
func TestUserRuntimeServiceBindingNativeRPC(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	targetVersion := atomic.Int64{}
	targetVersion.Store(1)
	projection := func() map[string]any {
		number, secret := int(targetVersion.Load()), "old"
		if number == 2 {
			secret = "new"
		}
		return map[string]any{"apps": []any{map[string]any{
			"namespace": "acme",
			"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
			"workers": []any{
				map[string]any{"worker": "web", "active": 1, "version": map[string]any{
					"number": 1, "bundle_sha": "shaA",
					"bindings": []any{map[string]any{"type": "service", "name": "SVC", "id": "api", "entrypoint": "Api"}},
				}},
				map[string]any{"worker": "api", "active": number, "version": map[string]any{
					"number": number, "bundle_sha": "shaB", "vars": map[string]string{"TOKEN": secret},
				}},
			},
		}}}
	}

	var httpRuns atomic.Int64
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(projection(), w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaB" {
				_, _ = w.Write([]byte(serviceNativeTargetBundle))
			} else {
				_, _ = w.Write([]byte(serviceNativeCallerBundle))
			}
		case "/v1/service/run":
			httpRuns.Add(1)
			http.Error(w, "should not be called", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"), HostCacheTTLMs: 20,
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "rpc:hi-bob-old:42" {
		t.Fatalf("native rpc = %d %q (want rpc:hi-bob-old:42)", resp.StatusCode, body)
	}
	targetVersion.Store(2)
	time.Sleep(60 * time.Millisecond)
	resp, body = fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "rpc:hi-bob-new:42" {
		t.Fatalf("service secret update = %d %q (want rpc:hi-bob-new:42)", resp.StatusCode, body)
	}
	if n := httpRuns.Load(); n != 0 {
		t.Fatalf("HTTP /v1/service/run was called %d times; native RPC should not use it", n)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const serviceNativeLogCallerBundle = `
export default {
  async fetch(req, env) { return await env.SVC.fetch("http://service/"); },
};
`

const serviceNativeTargetLogBundle = `
export default {
  async fetch() {
    console.log("native-service-target");
    return new Response("target");
  },
};
`

// TestUserRuntimeServiceBindingNativeTargetLogTail verifies that a service
// target loaded through the shared workerLoader keeps its own trusted identity.
func TestUserRuntimeServiceBindingNativeTargetLogTail(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{
			map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaA",
				"bindings": []any{map[string]any{"type": "service", "name": "SVC", "id": "api"}},
			}},
			map[string]any{"worker": "api", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaB",
			}},
		},
	}}}

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaB" {
				_, _ = w.Write([]byte(serviceNativeTargetLogBundle))
			} else {
				_, _ = w.Write([]byte(serviceNativeLogCallerBundle))
			}
		case "/v1/internal/logs":
			http.Error(w, "unexpected push", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), LogToken: testJWTKey("log"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "target" {
		t.Fatalf("native fetch = %d %q (want target)", resp.StatusCode, body)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodGet, public+"/v1/internal/logs/events?ns=acme&worker=api", nil)
		req.Header.Set("Authorization", testJWTAuthorization("log"))
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var page struct {
			Events []struct {
				Event map[string]any `json:"event"`
			} `json:"events"`
		}
		if err := json.NewDecoder(res.Body).Decode(&page); err != nil {
			res.Body.Close()
			t.Fatal(err)
		}
		res.Body.Close()
		if len(page.Events) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("service target acme/api missing from local Tail ring")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const doHintBundle = `
export default {
  async fetch(req, env) {
    await env.ROOM.get("a").fetch("http://do/");
    await env.ROOM.get("a").fetch("http://do/");
    return new Response("ok");
  },
};
`

// TestUserRuntimeDOOwnerHintDirectCall covers ADR-105: the DO facade calls the
// router (cell-agent) once, learns the owner + ticket, and calls the owner
// directly on the next invoke (carrying the ticket instead of the scope token).
func TestUserRuntimeDOOwnerHintDirectCall(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaWeb", "storage_id": "ds_test",
			"bindings": []any{map[string]any{"type": "do", "name": "ROOM", "id": "Room"}},
		}}},
	}}}

	var routerHits, ticketHits atomic.Int64
	var stub *httptest.Server
	stub = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(doHintBundle))
		case "/v1/do/invoke":
			if verifyTestDOTicket(r.Header.Get("Authorization")) == nil {
				ticketHits.Add(1)
			} else {
				routerHits.Add(1)
				w.Header().Set("x-cellhive-do-owner", strings.TrimPrefix(stub.URL, "http://"))
				w.Header().Set("x-cellhive-do-owner-ticket", testDOTicket())
				w.Header().Set("x-cellhive-do-owner-exp", fmt.Sprint(time.Now().Add(time.Minute).UnixMilli()))
			}
			_, _ = w.Write([]byte("h"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "ok" {
		t.Fatalf("do hint = %d %q (want ok)", resp.StatusCode, body)
	}
	if routerHits.Load() != 1 || ticketHits.Load() != 1 {
		t.Fatalf("router=%d direct=%d, want 1 and 1", routerHits.Load(), ticketHits.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const latencyBundle = `
export default {
  async fetch(req, env) {
    const doT = [];
    for (let i = 0; i < 8; i++) { const t = performance.now(); await env.ROOM.get("a").fetch("http://do/"); doT.push(performance.now() - t); }
    const svcT = [];
    for (let i = 0; i < 8; i++) { const t = performance.now(); await env.SVC.greet("x"); svcT.push(performance.now() - t); }
    return Response.json({ do: doT, svc: svcT });
  },
};
`

const latencyTargetBundle = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Api extends WorkerEntrypoint { async greet(n) { return "hi-" + n; } }
export default { async fetch() { return new Response("t"); } };
`

// runFastPathLatency measures, inside the worker, the per-call latency of a
// service RPC and a DO fetch, with the ADR-102/105 fast paths enabled or
// disabled. The stub injects a delay on the router/service hop so the saved
// round trip is visible.
func runFastPathLatency(t *testing.T, serviceNative, doDirect string) (doFirstMs, doSteadyMs, svcMs float64) {
	t.Helper()
	const hopDelay = 20 * time.Millisecond
	var routerHops, serviceHops atomic.Int32
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{
			map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaWeb", "storage_id": "ds_test",
				"bindings": []any{
					map[string]any{"type": "do", "name": "ROOM", "id": "Room"},
					map[string]any{"type": "service", "name": "SVC", "id": "api", "entrypoint": "Api"},
				},
			}},
			map[string]any{"worker": "api", "active": 1, "version": map[string]any{"number": 1, "bundle_sha": "shaApi"}},
		},
	}}}
	var stub *httptest.Server
	stub = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaApi" {
				_, _ = w.Write([]byte(latencyTargetBundle))
			} else {
				_, _ = w.Write([]byte(latencyBundle))
			}
		case "/v1/do/invoke":
			if verifyTestDOTicket(r.Header.Get("Authorization")) != nil {
				routerHops.Add(1)
				time.Sleep(hopDelay) // router hop cost
				w.Header().Set("x-cellhive-do-owner", strings.TrimPrefix(stub.URL, "http://"))
				w.Header().Set("x-cellhive-do-owner-ticket", testDOTicket())
				w.Header().Set("x-cellhive-do-owner-exp", fmt.Sprint(time.Now().Add(time.Minute).UnixMilli()))
			}
			_, _ = w.Write([]byte("h"))
		case "/v1/service/run":
			serviceHops.Add(1)
			time.Sleep(hopDelay) // cell-agent + user-runtime JSON hop cost
			_ = json.NewEncoder(w).Encode(map[string]any{"result": "hi-x"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		ServiceNative: serviceNative, DoDirect: doDirect,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d body=%q", resp.StatusCode, body)
	}
	var out struct {
		Do  []float64 `json:"do"`
		Svc []float64 `json:"svc"`
	}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
	if len(out.Do) < 2 || len(out.Svc) == 0 {
		t.Fatalf("bad latency payload %q", body)
	}
	wantRouterHops := 1
	if doDirect == "0" {
		wantRouterHops = len(out.Do)
	}
	wantServiceHops := 0
	if serviceNative == "0" {
		wantServiceHops = len(out.Svc)
	}
	if int(routerHops.Load()) != wantRouterHops || int(serviceHops.Load()) != wantServiceHops {
		t.Fatalf("router hops=%d want %d, service hops=%d want %d", routerHops.Load(), wantRouterHops, serviceHops.Load(), wantServiceHops)
	}
	p50 := func(xs []float64) float64 {
		c := append([]float64(nil), xs...)
		sort.Float64s(c)
		return c[len(c)/2]
	}
	return out.Do[0], p50(out.Do[1:]), p50(out.Svc)
}

// TestUserRuntimeFastPathLatency quantifies ADR-102/105: with the fast paths on,
// the service RPC and the steady-state DO fetch avoid the hop (the stub delay),
// while the disabled mode pays it on every call.
func TestUserRuntimeFastPathLatency(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	offFirst, offSteady, offSvc := runFastPathLatency(t, "0", "0")
	onFirst, onSteady, onSvc := runFastPathLatency(t, "", "")
	t.Logf("fast paths OFF: do_first=%.2fms do_steady=%.2fms svc=%.2fms", offFirst, offSteady, offSvc)
	t.Logf("fast paths ON : do_first=%.2fms do_steady=%.2fms svc=%.2fms", onFirst, onSteady, onSvc)
	t.Logf("saved per DO invoke: %.2fms; per service RPC: %.2fms", offSteady-onSteady, offSvc-onSvc)
	if onSteady > offSteady {
		t.Fatalf("DO steady-state not faster: on=%.2f off=%.2f", onSteady, offSteady)
	}
	if onSvc > offSvc {
		t.Fatalf("service RPC not faster: on=%.2f off=%.2f", onSvc, offSvc)
	}
}

// TestUserRuntimeHostCacheGovernance covers the loader's per-host routing cache
// (ADR-115): negative caching, request coalescing (single flight), ETag
// revalidation, stale-on-error with backoff, and route add/remove.
func TestUserRuntimeHostCacheGovernance(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `export default { fetch() { return new Response("ok"); } };`

	projFor := func(hosts ...string) map[string]any {
		routes := []any{}
		for _, h := range hosts {
			routes = append(routes, map[string]any{"host": h, "worker": "web"})
		}
		return map[string]any{"apps": []any{map[string]any{
			"namespace": "acme",
			"routes":    routes,
			"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaHostCache",
			}}},
		}}}
	}

	var mu sync.Mutex
	proj := projFor("app.test")
	hostFetches := map[string]int{}
	sawIfNoneMatch := false
	failHost := false

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			mu.Lock()
			p := proj
			if r.URL.Path == "/v1/control/host" {
				h := strings.ToLower(r.URL.Query().Get("host"))
				if i := strings.LastIndex(h, ":"); i > 0 {
					h = h[:i]
				}
				hostFetches[h]++
				if r.Header.Get("if-none-match") != "" {
					sawIfNoneMatch = true
				}
			}
			fail := failHost
			mu.Unlock()
			if r.URL.Path == "/v1/control/host" && fail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			serveProjection(p, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		HostCacheTTLMs: 200,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func(host string) (int, string) {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = host
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch %s: %v", host, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	count := func(host string) int {
		mu.Lock()
		defer mu.Unlock()
		return hostFetches[host]
	}

	// Unknown host: 404 twice, but only one upstream lookup (negative cache).
	if code, _ := fetch("nope.test"); code != 404 {
		t.Fatalf("unknown host = %d, want 404", code)
	}
	if code, _ := fetch("nope.test"); code != 404 {
		t.Fatalf("unknown host (2nd) = %d, want 404", code)
	}
	if n := count("nope.test"); n != 1 {
		t.Fatalf("unknown host upstream fetches = %d, want 1 (negative cached)", n)
	}

	// Cold known host: concurrent requests coalesce into one upstream fetch.
	var wg sync.WaitGroup
	codes := make([]int, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], _ = fetch("app.test")
		}(i)
	}
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("concurrent fetch %d = %d, want 200", i, c)
		}
	}
	if n := count("app.test"); n != 1 {
		t.Fatalf("app.test upstream fetches = %d, want 1 (single flight)", n)
	}

	// Past the TTL a revalidation runs (with If-None-Match) and the request is
	// still served (stale-while-revalidate).
	time.Sleep(450 * time.Millisecond)
	if code, body := fetch("app.test"); code != 200 || body != "ok" {
		t.Fatalf("revalidate fetch = %d %q", code, body)
	}
	time.Sleep(150 * time.Millisecond) // let the background refresh land
	if n := count("app.test"); n < 2 {
		t.Fatalf("app.test upstream fetches = %d, want >= 2 after TTL", n)
	}
	if !sawIfNoneMatch {
		t.Fatal("revalidation did not send If-None-Match")
	}

	// Upstream failure: stale is still served, and the failure backoff stops a
	// retry on every request.
	mu.Lock()
	failHost = true
	before := hostFetches["app.test"]
	mu.Unlock()
	time.Sleep(450 * time.Millisecond)
	if code, _ := fetch("app.test"); code != 200 {
		t.Fatalf("stale-on-error = %d, want 200", code)
	}
	if code, _ := fetch("app.test"); code != 200 {
		t.Fatalf("stale-on-error (2nd) = %d, want 200", code)
	}
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	after := hostFetches["app.test"]
	mu.Unlock()
	if after-before > 1 {
		t.Fatalf("failure backoff did not hold: %d extra upstream fetches", after-before)
	}

	// Route removal propagates: the first post-TTL request may serve stale, then
	// the refreshed pointer makes the host unknown (404).
	mu.Lock()
	failHost = false
	proj = projFor() // no hosts
	mu.Unlock()
	// Wait out the failure backoff (up to 1s) plus the TTL, then poll until the
	// refreshed pointer makes the host unknown.
	time.Sleep(1400 * time.Millisecond)
	code := 0
	for i := 0; i < 10; i++ {
		_, _ = fetch("app.test")
		if code, _ = fetch("app.test"); code == 404 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if code != 404 {
		t.Fatalf("removed route = %d, want 404", code)
	}

	// A newly added host becomes routable.
	mu.Lock()
	proj = projFor("new.test")
	mu.Unlock()
	if code, body := fetch("new.test"); code != 200 || body != "ok" {
		t.Fatalf("new host = %d %q, want 200 ok", code, body)
	}
	cancel()
}

// TestUserRuntimeRoutingScale covers the two scale guards (ADR-116): unknown-host
// lookup throttling (a Host-scan cannot amplify into cell-agent) and routing
// revision polling (revoked routes stop being served well before the host TTL).
func TestUserRuntimeRoutingScale(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `export default { fetch() { return new Response("ok"); } };`
	projFor := func(hosts ...string) map[string]any {
		routes := []any{}
		for _, h := range hosts {
			routes = append(routes, map[string]any{"host": h, "worker": "web"})
		}
		return map[string]any{"apps": []any{map[string]any{
			"namespace": "acme",
			"routes":    routes,
			"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaScale",
			}}},
		}}}
	}

	var mu sync.Mutex
	proj := projFor("app.test")
	hostFetches := 0
	routePolls := 0

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			mu.Lock()
			p := proj
			if r.URL.Path == "/v1/control/host" {
				hostFetches++
			}
			if r.URL.Path == "/v1/control/routes" {
				routePolls++ // the loader only polls this for change detection
			}
			mu.Unlock()
			serveProjection(p, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		HostCacheTTLMs:      10000, // long: only the rev poll may invalidate
		RevPollMs:           150,
		HostLookupMaxPerSec: 5,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func(host string) int {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = host
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch %s: %v", host, err)
		}
		defer resp.Body.Close()
		_, _ = io.ReadAll(resp.Body)
		return resp.StatusCode
	}
	countHost := func() int { mu.Lock(); defer mu.Unlock(); return hostFetches }

	// Host scan: 40 unique unknown hosts, at most a few upstream lookups.
	before := countHost()
	for i := 0; i < 40; i++ {
		if code := fetch(fmt.Sprintf("scan-%d.test", i)); code != 404 {
			t.Fatalf("scan host %d = %d, want 404", i, code)
		}
	}
	if n := countHost() - before; n > 8 {
		t.Fatalf("unknown-host lookups = %d for 40 scan requests, want <= 8 (throttled)", n)
	}
	// Let the lookup window reset before the next part.
	time.Sleep(1200 * time.Millisecond)

	// Revocation: with a 10s host TTL, only the rev poll can expire the entry.
	if code := fetch("app.test"); code != 200 {
		t.Fatalf("warm app.test = %d, want 200", code)
	}
	mu.Lock()
	proj = projFor() // route removed
	mu.Unlock()
	code := 0
	start := time.Now()
	for i := 0; i < 30; i++ {
		code = fetch("app.test")
		if code == 404 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if code != 404 {
		t.Fatalf("revoked route = %d, want 404", code)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("revocation took %v (rev poll should beat the 10s host TTL)", elapsed)
	}
	mu.Lock()
	polls := routePolls
	mu.Unlock()
	if polls == 0 {
		t.Fatal("loader never polled the routing projection for changes")
	}
	cancel()
}

// TestUserRuntimeBindingOnlyRedeployTakesEffect covers the loader's cache id: a
// redeploy that keeps the same bundle but changes bindings/vars is a NEW version,
// so it must get a fresh loaded worker (isolate + env), not the cached one.
func TestUserRuntimeBindingOnlyRedeployTakesEffect(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `export default { fetch(req, env) { return new Response("mode:" + (env.MODE || "none")); } };`

	var mu sync.Mutex
	vars := map[string]string{"MODE": "v1"}
	number := 1
	hyperdriveLookups := 0
	proj := func() map[string]any {
		return map[string]any{"apps": []any{map[string]any{
			"namespace": "acme",
			"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
			"workers": []any{map[string]any{"worker": "web", "active": number, "version": map[string]any{
				"number": number, "bundle_sha": "shaBindOnly", "vars": vars,
				"bindings": []any{map[string]any{"type": "hyperdrive", "name": "DB", "id": "missing"}},
			}}},
		}}}
	}

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			mu.Lock()
			p := proj()
			mu.Unlock()
			serveProjection(p, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		case "/v1/internal/hyperdrive":
			mu.Lock()
			hyperdriveLookups++
			mu.Unlock()
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		RevPollMs: 150,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func() string {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = "app.test"
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if got := fetch(); got != "mode:v1" {
		t.Fatalf("v1 = %q, want mode:v1", got)
	}
	if got := fetch(); got != "mode:v1" {
		t.Fatalf("second v1 = %q, want mode:v1", got)
	}
	mu.Lock()
	lookups := hyperdriveLookups
	mu.Unlock()
	if lookups != 2 {
		t.Fatalf("v1 hyperdrive resolution lookups = %d, want 2 (worker version must be prepared once)", lookups)
	}

	// Binding/vars-only redeploy: same bundle sha, new version number.
	mu.Lock()
	number, vars = 2, map[string]string{"MODE": "v2"}
	mu.Unlock()
	got := ""
	for i := 0; i < 20; i++ {
		if got = fetch(); got == "mode:v2" {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if got != "mode:v2" {
		t.Fatalf("after binding-only redeploy = %q, want mode:v2 (loader cached the old isolate)", got)
	}
	mu.Lock()
	lookups = hyperdriveLookups
	mu.Unlock()
	if lookups != 4 {
		t.Fatalf("hyperdrive resolution lookups after v2 = %d, want 4 (one preparation per version)", lookups)
	}
	cancel()
}

// TestUserRuntimeServiceDispatchVersionRefreshesEnv covers ADR-127 on the
// internal dispatch path: a binding/vars-only redeploy keeps the bundle sha but
// bumps the version, and the loaded isolate must be keyed by (worker, version,
// sha) so the new env takes effect instead of the cached one.
func TestUserRuntimeServiceDispatchVersionRefreshesEnv(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `
import { WorkerEntrypoint } from "cloudflare:workers";
export class Probe extends WorkerEntrypoint {
  async which() { return "mode:" + (this.env.MODE || "none"); }
}
export default { async fetch() { return new Response("probe"); } };
`
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Same bundle sha every time; only the version and vars change.
	call := func(version int, mode string) string {
		payload, _ := json.Marshal(map[string]any{
			"namespace": "acme", "worker": "probe", "bundle_sha": "shaSame",
			"version": version, "entrypoint": "Probe", "method": "which", "args": []any{},
			"bindings": map[string]any{}, "vars": map[string]any{"MODE": mode},
		})
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://127.0.0.1:%d/v1/services/run", internalPort), bytes.NewReader(payload))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("services/run: %v", err)
		}
		defer resp.Body.Close()
		var out struct {
			Result string `json:"result"`
			Error  string `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		if out.Error != "" {
			t.Fatalf("services/run error = %s", out.Error)
		}
		return out.Result
	}
	if got := call(1, "v1"); got != "mode:v1" {
		t.Fatalf("v1 = %q, want mode:v1", got)
	}
	if got := call(2, "v2"); got != "mode:v2" {
		t.Fatalf("same-sha version bump = %q, want mode:v2 (isolate keyed by sha only)", got)
	}
	cancel()
	select {
	case <-ctx.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("did not exit")
	}
}

// nonFetchEnvTenant exercises queue()/scheduled() with the worker's bindings.
const nonFetchEnvTenant = `
import {env as importedEnv} from "cloudflare:workers";
const capturedDB = importedEnv.DB;
export default {
  async fetch() { return new Response("tenant"); },
  async queue(batch, env) {
    const kv = env.KV ? await env.KV.get("k") : null;
    // CF MessageBatch parity (ADR-154) + per-message outcomes (ADR-155).
    const shape = [Array.isArray(batch), batch.messages === batch, batch.length,
      typeof batch.queue, typeof batch.ackAll, typeof batch.retryAll,
      typeof batch[0].ack, typeof batch[0].retry].join(":");
    // Body "retry" asks for a delayed retry; anything else is explicitly acked.
    const body = batch[0].body;
    if (body === "retry") batch[0].retry({ delaySeconds: 3 });
    else batch[0].ack();
    return "q:kv=" + kv + ";var=" + (env.MY_VAR || "-") + ";b=" + shape;
  },
  async scheduled(event, env) {
    const results = await Promise.allSettled([
      env.DB.prepare("SELECT 1 AS n").all(),
      Promise.resolve().then(() => env.KV.put("k", "v")),
    ]);
    const failures = results.filter(r => r.status === "rejected");
    if (failures.length) throw Error(failures.map(r => String(r.reason)).join(", "));
    try { await capturedDB.prepare("SELECT 1 AS n").all(); }
    catch (error) {
      if (error.code === "subrequest_limit_exceeded") return "row=" + results[0].value.results[0].n + ";var=" + env.MY_VAR;
      throw error;
    }
    throw Error("captured D1 bypassed subrequest limit");
  },
};
`

// TestUserRuntimeDispatchInjectsBindings covers ADR-128: queue()/scheduled()
// dispatch bodies carry no binding spec, so the runtime resolves it from
// cell-agent once per (worker, version) and the handler sees the same env as
// fetch(). A failing spec fetch must not wedge dispatch (fail open).
func TestUserRuntimeDispatchInjectsBindings(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	var mu sync.Mutex
	var specVersion string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(nonFetchEnvTenant))
		case "/v1/internal/worker/bindings":
			mu.Lock()
			specVersion = r.URL.Query().Get("version")
			mu.Unlock()
			if r.URL.Query().Get("worker") == "nobind" {
				http.Error(w, "boom", 500)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"limits": map[string]int{"subrequests": 2},
				"bindings": map[string]any{
					"DB": map[string]any{
						"kind": "d1", "ns": "acme", "name": "DB",
						"authorization": map[string]any{"ns": "acme", "kind": "d1", "name": "DB", "worker": "consumer", "version": 3, "resource": "acme/db"},
					},
					"KV": map[string]any{
						"kind": "kv", "ns": "acme", "name": "KV",
						"authorization": map[string]any{"ns": "acme", "kind": "kv", "name": "KV", "worker": "consumer", "version": 3, "resource": "acme/__kv__/main"},
					},
				},
				"vars": map[string]any{"MY_VAR": "x"},
			})
		case "/v1/kv/put":
			w.WriteHeader(http.StatusNoContent)
		case "/v1/d1/query":
			io.WriteString(w, `{"results":[{"columns":["n"],"rows":[[1]]}]}`)
		case "/v1/kv/get":
			_, _ = w.Write([]byte("hello"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	dispatchQueueBody := func(bodyB64, id string) map[string]any {
		payload, _ := json.Marshal(map[string]any{
			"namespace": "acme", "worker": "consumer", "bundle_sha": "shaNB", "version": 3,
			"queue":    "q",
			"messages": []any{map[string]any{"id": id, "body": bodyB64, "content_type": "text/plain", "attempts": 1}},
		})
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://127.0.0.1:%d/v1/queues/dispatch", internalPort), bytes.NewReader(payload))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("queue dispatch: %v", err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}
	dispatch := func(path, worker string, version int) map[string]any {
		payload, _ := json.Marshal(map[string]any{
			"namespace": "acme", "worker": worker, "bundle_sha": "shaNB", "version": version,
			"queue": "q", "kind": "cron", "scheduled_time_ms": int64(1),
			"messages": []any{map[string]any{"id": "m1", "body": "aGk=", "content_type": "text/plain", "attempts": 1}},
		})
		req, _ := http.NewRequest(http.MethodPost,
			fmt.Sprintf("http://127.0.0.1:%d%s", internalPort, path), bytes.NewReader(payload))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}
	// Queue dispatch: no bindings in the body -> resolved from cell-agent.
	out := dispatch("/v1/queues/dispatch", "consumer", 3)
	if out["result"] != "q:kv=hello;var=x;b=true:true:1:string:function:function:function:function" {
		t.Fatalf("queue result = %v, want the CF MessageBatch shape (ADR-154)", out["result"])
	}
	// Explicit ack() is reported back to the runner (ADR-155).
	if ack, _ := out["ack"].([]any); len(ack) != 1 || ack[0] != "m1" {
		t.Fatalf("ack = %v, want [m1]", out["ack"])
	}
	if retry, _ := out["retry"].([]any); len(retry) != 0 {
		t.Fatalf("retry = %v, want empty", out["retry"])
	}
	// retry({delaySeconds}) is reported with its delay.
	retryOut := dispatchQueueBody("cmV0cnk=", "m2")
	if retry, _ := retryOut["retry"].([]any); len(retry) != 1 {
		t.Fatalf("retry = %v, want one spec", retryOut["retry"])
	} else if spec, _ := retry[0].(map[string]any); spec["id"] != "m2" || spec["delay_seconds"] != float64(3) {
		t.Fatalf("retry spec = %v, want {m2, 3s}", spec)
	}
	mu.Lock()
	got := specVersion
	mu.Unlock()
	if got != "3" {
		t.Fatalf("bindings lookup version = %q, want 3 (must match the dispatched version)", got)
	}
	// Scheduled dispatch shares the same isolate/env resolution.
	if out := dispatch("/v1/timers/dispatch", "consumer", 3); out["result"] != "row=1;var=x" {
		t.Fatalf("scheduled dispatch = %v, want D1 row and enforced quota", out)
	}
	// Fail open: a failing binding-spec fetch must not wedge the dispatch.
	if out := dispatch("/v1/queues/dispatch", "nobind", 1); out["result"] != "q:kv=null;var=-;b=true:true:1:string:function:function:function:function" {
		t.Fatalf("fail-open result = %v, want q:kv=null;var=- + CF shape", out["result"])
	}
	cancel()
}

// TestUserRuntimeHyperdriveResolvesFromPlatform covers ADR-129: a hyperdrive
// binding whose id names a registered resource is resolved through cell-agent
// (the origin URL never lives in the version metadata); an unresolvable binding
// is omitted from env rather than injected empty.
func TestUserRuntimeHyperdriveResolvesFromPlatform(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `
export default {
  async fetch(req, env) {
    return new Response("hd:" + (env.HYDR ? env.HYDR.connectionString : "none"));
  },
};
`
	const origin = "postgres://u:p@db.internal:5432/app"
	var mu sync.Mutex
	var askedRef string
	workerSpec := func(worker, ref string) map[string]any {
		return map[string]any{"worker": worker, "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaHD",
			"bindings": []any{map[string]any{"type": "hyperdrive", "name": "HYDR", "id": ref}},
		}}
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes": []any{
			map[string]any{"host": "hd.test", "worker": "hd"},
			map[string]any{"host": "nohd.test", "worker": "nohd"},
		},
		"workers": []any{workerSpec("hd", "hdres"), workerSpec("nohd", "missingres")},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		case "/v1/internal/hyperdrive":
			mu.Lock()
			askedRef = r.URL.Query().Get("name")
			mu.Unlock()
			if r.URL.Query().Get("name") != "hdres" {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"connection_string": origin})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func(host string) string {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = host
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch %s: %v", host, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if got := fetch("hd.test"); got != "hd:"+origin {
		t.Fatalf("hyperdrive env = %q, want the resolved origin URL", got)
	}
	mu.Lock()
	ref := askedRef
	mu.Unlock()
	if ref != "hdres" {
		t.Fatalf("resolved ref = %q, want hdres (the binding id)", ref)
	}
	if got := fetch("nohd.test"); got != "hd:none" {
		t.Fatalf("unresolvable binding = %q, want the binding omitted (hd:none)", got)
	}
	cancel()
}

// TestUserRuntimeRouteStripPrefix covers mount semantics (ADR-131): a route's
// path prefix is always removed before the worker (and its assets) see the
// request; "" / "/" mounts the whole host; prefix matching respects segment
// boundaries.
func TestUserRuntimeRouteStripPrefix(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `
export default {
  async fetch(req) {
    const u = new URL(req.url);
    const body = req.method === "POST" ? await req.text() : "";
    return new Response("p=" + u.pathname + ";q=" + u.search + ";b=" + body);
  },
};
`
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes": []any{
			map[string]any{"host": "api.test", "path": "/api", "worker": "api"},
			map[string]any{"host": "root.test", "path": "", "worker": "api"},
			map[string]any{"host": "only.test", "path": "/api", "worker": "api"},
		},
		"workers": []any{map[string]any{"worker": "api", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaStrip",
		}}},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	call := func(host, path, method, body string) (int, string) {
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, _ := http.NewRequest(method, public+path, rdr)
		req.Host = host
		if body != "" {
			req.Header.Set("content-type", "text/plain")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s%s: %v", host, path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := call("api.test", "/api/users?x=1", "GET", ""); code != 200 || body != "p=/users;q=?x=1;b=" {
		t.Fatalf("stripped GET = %d %q, want p=/users;q=?x=1;b=", code, body)
	}
	if code, body := call("api.test", "/api", "GET", ""); code != 200 || body != "p=/;q=;b=" {
		t.Fatalf("stripped root = %d %q, want p=/;q=;b=", code, body)
	}
	if code, body := call("api.test", "/api/echo", "POST", "hi"); code != 200 || body != "p=/echo;q=;b=hi" {
		t.Fatalf("stripped POST = %d %q, want body + stripped path", code, body)
	}
	// A "" / "/" route mounts the whole host: nothing is stripped.
	if code, body := call("root.test", "/api/users", "GET", ""); code != 200 || body != "p=/api/users;q=;b=" {
		t.Fatalf("root mount GET = %d %q, want the full path", code, body)
	}
	// Segment boundary: /apix must not match the /api route.
	if code, _ := call("only.test", "/apix", "GET", ""); code != 404 {
		t.Fatalf("boundary match = %d, want 404 for /apix", code)
	}
	if code, body := call("only.test", "/api/x", "GET", ""); code != 200 || body != "p=/x;q=;b=" {
		t.Fatalf("boundary positive = %d %q, want the stripped path", code, body)
	}
	cancel()
}

// TestUserRuntimeColdLookupFailureRecovers covers the cold-entry poison fix: a
// transient lookup failure for a host that was never cached must not black-hole
// the host until LRU eviction; once the upstream recovers (and the backoff
// window passes) the next request must succeed.
func TestUserRuntimeColdLookupFailureRecovers(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `export default { fetch() { return new Response("ok"); } };`
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaCold",
		}}},
	}}}
	var mu sync.Mutex
	failing := true
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/control/host":
			mu.Lock()
			fail := failing
			mu.Unlock()
			if fail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func() int {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = "app.test"
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := fetch(); code != http.StatusServiceUnavailable {
		t.Fatalf("cold failure = %d, want 503", code)
	}
	mu.Lock()
	failing = false
	mu.Unlock()
	var last int
	deadline = time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if last = fetch(); last == http.StatusOK {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if last != http.StatusOK {
		t.Fatalf("host stayed poisoned after upstream recovery: last = %d", last)
	}
	cancel()
}

// TestUserRuntimeNodejsCompatFlagApplied covers ADR-134: the version's
// compatibility flags/date must reach LOADER.get, so node:* modules behave in
// production exactly as they do in `cellhive dev`.
func TestUserRuntimeNodejsCompatFlagApplied(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	const tenant = `
import { Buffer } from "node:buffer";
export default { fetch() { return new Response("buf:" + typeof Buffer.from); } };
`
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes": []any{
			map[string]any{"host": "compat.test", "worker": "webc"},
			map[string]any{"host": "plain.test", "worker": "webp"},
		},
		"workers": []any{
			map[string]any{"worker": "webc", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaCompat",
				"compat_date": "2026-06-22", "compat_flags": []any{"nodejs_compat"},
			}},
			map[string]any{"worker": "webp", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaPlain",
			}},
		},
	}}}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(tenant))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = Run(ctx, workerd, capnpPath) }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	fetch := func(host string) (int, string) {
		req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
		req.Host = host
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("fetch %s: %v", host, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := fetch("compat.test"); code != http.StatusOK || body != "buf:function" {
		t.Fatalf("nodejs_compat worker = %d %q, want 200 buf:function", code, body)
	}
	// Without the flag the node: import must fail to load (proves the flag was
	// actually applied above rather than being always on).
	if code, _ := fetch("plain.test"); code == http.StatusOK {
		t.Fatalf("worker without nodejs_compat loaded node:buffer (flags not gated)")
	}
	cancel()
}

// TestUserRuntimeCrossNamespaceServiceBinding covers ADR-144: a service binding
// to "ns/worker" is dispatched over the JSON path with the caller's ns (scope
// token) and a separate target_ns, and reaches the target worker.
func TestUserRuntimeCrossNamespaceServiceBinding(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{
		map[string]any{
			"namespace": "acme",
			"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
			"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaA",
				"bindings": []any{map[string]any{
					"type": "service", "name": "SVC", "id": "team/api",
					"ns": "team", "caller_ns": "acme", "target": "api", "authorization": map[string]any{"ns": "acme", "kind": "service", "name": "SVC"},
				}},
			}}},
		},
		map[string]any{
			"namespace": "team",
			"workers": []any{map[string]any{"worker": "api", "active": 1, "version": map[string]any{
				"number": 1, "bundle_sha": "shaB",
			}}},
		},
	}}

	var internalPort, publicPort int
	var gotNS, gotTargetNS, gotWorker atomic.Value
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			if r.URL.Query().Get("sha") == "shaB" {
				_, _ = w.Write([]byte(serviceTargetBundle))
			} else {
				_, _ = w.Write([]byte(serviceCallerBundle))
			}
		case "/v1/service/fetch":
			gotNS.Store(r.URL.Query().Get("ns"))
			gotTargetNS.Store(r.URL.Query().Get("target_ns"))
			gotWorker.Store(r.URL.Query().Get("worker"))
			// Mimic cell-agent: resolve the target namespace and forward.
			raw, _ := io.ReadAll(r.Body)
			payload, _ := json.Marshal(map[string]any{
				"namespace": "team", "worker": r.URL.Query().Get("worker"), "bundle_sha": "shaB",
				"method": r.Header.Get("x-cellhive-req-method"), "url": r.Header.Get("x-cellhive-req-url"),
				"content_type": r.Header.Get("x-cellhive-req-content-type"),
				"body":         base64.StdEncoding.EncodeToString(raw),
				"bindings":     map[string]any{}, "vars": map[string]any{},
			})
			req, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/v1/services/fetch", internalPort), bytes.NewReader(payload))
			req.Header.Set("content-type", "application/json")
			req.Header.Set("Authorization", testJWTAuthorization("dispatch"))
			resp, err := noProxyClient().Do(req)
			if err != nil {
				http.Error(w, err.Error(), 502)
				return
			}
			defer resp.Body.Close()
			w.Header().Set("content-type", resp.Header.Get("content-type"))
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort = freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), DispatchToken: testJWTKey("dispatch"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		ServiceNative: "0", // force the JSON path so the query params are observable
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "svc:from-B:hi" {
		t.Fatalf("cross-ns service binding = %d %q (want svc:from-B:hi)", resp.StatusCode, body)
	}
	if n, _ := gotNS.Load().(string); n != "acme" {
		t.Fatalf("caller ns sent = %q, want acme", n)
	}
	if n, _ := gotTargetNS.Load().(string); n != "team" {
		t.Fatalf("target_ns sent = %q, want team", n)
	}
	if w, _ := gotWorker.Load().(string); w != "api" {
		t.Fatalf("worker sent = %q, want api", w)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const traceTenantBundle = `
export default {
  async fetch(req, env) {
    await env.KV.get("k");
    return new Response(req.headers.get("traceparent") || "");
  },
};
`

// TestUserRuntimeTraceContextPropagation covers ADR-146: the inbound W3C
// traceparent reaches the tenant handler (generated when absent) and the same
// value is propagated on the tenant's facade call to cell-agent.
func TestUserRuntimeTraceContextPropagation(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaWeb",
			"bindings": []any{map[string]any{"type": "kv", "name": "KV", "id": "acme/__kv__/main"}},
		}}},
	}}}

	var mu sync.Mutex
	var facadeTrace string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(traceTenantBundle))
		case "/v1/kv/get":
			mu.Lock()
			facadeTrace = r.Header.Get("traceparent")
			mu.Unlock()
			_, _ = w.Write([]byte("v"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	valid := func(tp string) bool {
		parts := strings.Split(tp, "-")
		return len(parts) == 4 && parts[0] == "00" && len(parts[1]) == 32 && len(parts[2]) == 16 &&
			regexp.MustCompile(`^[0-9a-f]+$`).MatchString(parts[1])
	}
	// Generated when the client sends none.
	_, body := fetchHost(t, client, public, "/")
	if !valid(body) {
		t.Fatalf("tenant saw traceparent %q, want a generated W3C value", body)
	}
	// Preserved when the client supplies one.
	const given = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req, _ := http.NewRequest(http.MethodGet, public+"/", nil)
	req.Host = "app.test"
	req.Header.Set("host", "app.test")
	req.Header.Set("traceparent", given)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(raw) != given {
		t.Fatalf("tenant saw %q, want the client's traceparent", string(raw))
	}
	// The props-bound binding path receives invocation context explicitly over
	// RPC; it must carry the client's traceparent without shared globals.
	mu.Lock()
	defer mu.Unlock()
	if facadeTrace != given {
		t.Fatalf("props-bound facade traceparent = %q, want %q", facadeTrace, given)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const vectorizeTenant = `
export default {
  async fetch(req, env) {
    const ins = await env.INDEX.insert([{ id: "a", values: [1, 0], metadata: { lang: "en" } }]);
    const up = await env.INDEX.upsert([{ id: "b", values: [0, 1], namespace: "eu" }]);
    const q = await env.INDEX.query([1, 0], { topK: 2, returnValues: true, returnMetadata: "all" });
    const d = await env.INDEX.describe();
    const g = await env.INDEX.getByIds(["a"]);
    const del = await env.INDEX.deleteByIds(["b"]);
    const lv = await env.INDEX.listVectors({ count: 10 });
    return Response.json({
      insCount: ins.count, insMut: typeof ins.mutationId === "string",
      upCount: up.count,
      qCount: q.count, qID: q.matches[0].id, qScore: q.matches[0].score,
      qVals: q.matches[0].values, qMeta: q.matches[0].metadata,
      dims: d.dimensions, metric: d.metric, vectors: d.vectorCount,
      gID: g[0].id, gVals: g[0].values,
      delCount: del.count, lvIDs: lv.ids,
    });
  },
};
`

// TestUserRuntimeVectorizeBinding covers ADR-158: the vectorize facade in the
// loaded worker env (CH_FACADE_SPEC path) calls the platform index API with a
// scoped token and maps Cloudflare's request/response shapes.
func TestUserRuntimeVectorizeBinding(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaVec",
			"bindings": []any{map[string]any{"type": "vectorize", "name": "INDEX", "id": "docs"}},
		}}},
	}}}

	var scopeToken string
	var queryParams []string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(vectorizeTenant))
		case "/v1/vectorize/insert":
			scopeToken = r.Header.Get("Authorization")
			queryParams = append(queryParams, r.URL.Query().Get("ns")+"/"+r.URL.Query().Get("index"))
			_ = json.NewEncoder(w).Encode(map[string]any{"mutationId": "m1", "count": 1, "ids": []string{"a"}})
		case "/v1/vectorize/upsert":
			_ = json.NewEncoder(w).Encode(map[string]any{"mutationId": "m2", "count": 1, "ids": []string{"b"}})
		case "/v1/vectorize/query":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["topK"] != float64(2) || body["returnMetadata"] != "all" || body["returnValues"] != true {
				http.Error(w, "bad query body", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"count": 1,
				"matches": []any{map[string]any{
					"id": "a", "score": 0.99, "values": []float32{1, 0},
					"metadata": map[string]any{"lang": "en"},
				}},
			})
		case "/v1/vectorize/describe":
			_ = json.NewEncoder(w).Encode(map[string]any{"dimensions": 2, "metric": "cosine", "vectorCount": 2})
		case "/v1/vectorize/get":
			_ = json.NewEncoder(w).Encode([]any{map[string]any{"id": "a", "values": []float32{1, 0}}})
		case "/v1/vectorize/delete":
			_ = json.NewEncoder(w).Encode(map[string]any{"mutationId": "m3", "count": 1})
		case "/v1/vectorize/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"ids": []string{"a"}, "count": 1})
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d body=%q", resp.StatusCode, body)
	}
	const want = `{"insCount":1,"insMut":true,"upCount":1,"qCount":1,"qID":"a","qScore":0.99,"qVals":[1,0],"qMeta":{"lang":"en"},"dims":2,"metric":"cosine","vectors":2,"gID":"a","gVals":[1,0],"delCount":1,"lvIDs":["a"]}`
	if body != want {
		t.Fatalf("vectorize response = %q\nwant %q", body, want)
	}
	// The facade addressed the right index with a scoped token (ns/index query).
	if len(queryParams) == 0 || queryParams[0] != "acme/docs" {
		t.Fatalf("vectorize query params = %v, want acme/docs", queryParams)
	}
	if claims, err := verifyTestBindingJWT(scopeToken); err != nil || claims.Namespace != "acme" || claims.Kind != "vectorize" || claims.Name != "docs" {
		t.Fatalf("JS-minted binding claims = %+v, %v", claims, err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workerd did not exit after cancel")
	}
}

const telemetryTenantBundle = `
export default {
  async fetch(req, env) {
    return new Response("ok");
  },
};
`

// TestUserRuntimeTraceExport covers ADR-167 end to end: with a sampled
// traceparent (TraceSampleRatio=1) the loader reports an http.server span to
// cell-agent's /v1/internal/telemetry/spans.
func TestUserRuntimeTraceExport(t *testing.T) {
	if _, err := FindWorkerd(); err != nil {
		t.Skipf("workerd unavailable: %v", err)
	}
	proj := map[string]any{"apps": []any{map[string]any{
		"namespace": "acme",
		"routes":    []any{map[string]any{"host": "app.test", "worker": "web"}},
		"workers": []any{map[string]any{"worker": "web", "active": 1, "version": map[string]any{
			"number": 1, "bundle_sha": "shaTrace",
		}}},
	}}}
	var mu sync.Mutex
	var spans []map[string]any
	var token string
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/routes", "/v1/control/host", "/v1/control/worker":
			serveProjection(proj, w, r)
		case "/v1/internal/bundle":
			_, _ = w.Write([]byte(telemetryTenantBundle))
		case "/v1/internal/telemetry/spans":
			if r.Header.Get("x-cellhive-internal-token") != "" {
				t.Error("telemetry leaked legacy internal credential header")
			}
			var req struct {
				Spans []map[string]any `json:"spans"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			token = r.Header.Get("Authorization")
			spans = append(spans, req.Spans...)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"accepted":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer stub.Close()

	internalPort, publicPort := freePort(t), freePort(t)
	capnpPath, err := Render(t.TempDir(), Config{
		CellURL: stub.URL, CellToken: testJWTKey("internal"), BindingSigningKey: testJWTKey("scope"),
		InternalPort: internalPort, PublicPort: publicPort,
		PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js",
		TraceSampleRatio: 1,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	workerd, _ := FindWorkerd()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, workerd, capnpPath) }()
	client := noProxyClient()
	defer func() {
		cancel()
		client.CloseIdleConnections()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("workerd did not exit after cancel")
		}
	}()
	public := fmt.Sprintf("http://127.0.0.1:%d", publicPort)
	deadline := time.Now().Add(25 * time.Second)
	for {
		resp, err := client.Get(public + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("loader not healthy: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	resp, body := fetchHost(t, client, public, "/")
	if resp.StatusCode != 200 || body != "ok" {
		t.Fatalf("response = %d %q", resp.StatusCode, body)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		found := false
		for _, s := range spans {
			if s["name"] == "http.server" {
				found = true
			}
		}
		authorization := token
		mu.Unlock()
		if found {
			if err := verifyTestJWTAuthorization(authorization, "internal"); err != nil {
				t.Fatalf("telemetry internal JWT invalid: %v", err)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no http.server span reported: %v", spans)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
