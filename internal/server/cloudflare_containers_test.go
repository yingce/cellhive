package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"cellhive/internal/control"
)

func TestSandboxPreflightRetriesAfterLeaderCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache sandboxPreflightCache
		key := sandboxPreflightKey{image: "image"}
		leader, cancel := context.WithCancel(t.Context())
		defer cancel()
		leaderResult := make(chan error, 1)
		go func() {
			leaderResult <- cache.verify(leader, key, func() error {
				<-leader.Done()
				return leader.Err()
			})
		}()
		synctest.Wait()
		waiterResult := make(chan error, 1)
		probed := false
		go func() {
			waiterResult <- cache.verify(t.Context(), key, func() error {
				probed = true
				return nil
			})
		}()
		synctest.Wait()
		if probed {
			t.Fatal("waiter started a duplicate in-flight probe")
		}
		cancel()
		if err := <-leaderResult; !errors.Is(err, context.Canceled) {
			t.Fatalf("leader: got %v, want cancellation", err)
		}
		if err := <-waiterResult; err != nil || !probed {
			t.Fatalf("waiter: got %v, re-probed %t", err, probed)
		}
	})
}

func TestSandboxPreflightSuccessExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cache sandboxPreflightCache
		key := sandboxPreflightKey{image: "image"}
		probes := 0
		probe := func() error {
			probes++
			return nil
		}
		for range 2 {
			if err := cache.verify(t.Context(), key, probe); err != nil {
				t.Fatal(err)
			}
		}
		if probes != 1 {
			t.Fatalf("got %d probes before expiry, want 1", probes)
		}
		time.Sleep(sandboxPreflightTTL)
		if err := cache.verify(t.Context(), key, probe); err != nil {
			t.Fatal(err)
		}
		if probes != 2 {
			t.Fatalf("got %d probes after expiry, want 2", probes)
		}
	})
}

func TestSandboxPreparationReusesSuccessfulDigest(t *testing.T) {
	var creates atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /sandboxes":
			if creates.Add(1) == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"id":"probe-id"}`))
		case "GET /sandboxes/probe-id/endpoints/44772":
			_ = json.NewEncoder(w).Encode(map[string]string{"endpoint": "http://" + r.Host})
		case "GET /ping", "DELETE /sandboxes/probe-id":
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected OpenSandbox request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(backend.Close)
	s := newControlServer(t)
	s.Cfg.SandboxPrepareURL = backend.URL
	s.Cfg.SandboxPrepareKey = "provider-key"
	s.Cfg.SandboxRegistryHost = "registry.example"
	prepare := func(ns string, image string) error {
		return s.prepareCloudflareSandboxImages(t.Context(), ns, []control.ContainerConfig{{Images: map[string]string{"image": image}}})
	}
	first := "registry.example/acme/sandbox@sha256:" + strings.Repeat("a", 64)
	second := "registry.example/acme/sandbox@sha256:" + strings.Repeat("b", 64)
	if err := prepare("acme", first); err != nil {
		t.Fatal(err)
	}
	if err := prepare("acme", first); err != nil {
		t.Fatalf("second preparation should reuse the successful probe: %v", err)
	}
	if err := prepare("other", first); err == nil {
		t.Fatal("another namespace reused the probe")
	}
	if err := prepare("acme", second); err == nil {
		t.Fatal("new digest should run its own probe and surface the provider failure")
	}
	if err := prepare("acme", second); err != nil {
		t.Fatalf("failed probe should be retryable: %v", err)
	}
	s.Cfg.SandboxPrepareKey = "rotated-provider-key"
	if err := prepare("acme", first); err != nil {
		t.Fatal(err)
	}
	if got := creates.Load(); got != 4 {
		t.Fatalf("OpenSandbox created %d probes, want 4", got)
	}
}

func TestCloudflareManagedSandboxMetadata(t *testing.T) {
	digest := strings.Repeat("a", 64)
	var out cloudflareWorkerMetadata
	err := decodeCloudflareMetadata([]byte(`{
		"main_module":"worker.js",
		"exports":{"Sandbox":{"type":"durable-object","storage":"sqlite"}},
		"containers":[{"name":"sandbox-minimal-sandbox","class_name":"Sandbox","images":{"sandbox":"registry.example/acme/sandbox@sha256:`+digest+`"}}],
		"bindings":[{"type":"durable_object_namespace","class_name":"Sandbox","name":"SANDBOX"}]
	}`), &out)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Containers) != 1 || out.Containers[0].Name != "sandbox-minimal-sandbox" ||
		out.Containers[0].Images["sandbox"] != "registry.example/acme/sandbox@sha256:"+digest {
		t.Fatalf("unexpected declarations: %+v", out.Containers)
	}
}

func TestManagedSandboxImageRequiresNamespaceAndDigest(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example:443"
	digest := "@sha256:" + strings.Repeat("9", 64)
	if !s.managedSandboxImage("acme", "registry.example:443/acme/sandbox"+digest) {
		t.Fatal("rejected configured registry namespace and digest")
	}
	for _, image := range []string{
		"registry.example:443/acme/sandbox:latest",
		"registry.example:443/acme-other/sandbox" + digest,
		"registry.example/acme/sandbox" + digest,
		"registry.example:443/acme/../other/sandbox" + digest,
		"registry.example:443/acme/sandbox@sha256:123",
	} {
		if s.managedSandboxImage("acme", image) {
			t.Errorf("accepted unsupported reference %q", image)
		}
	}
}

func TestWranglerRegistryCredentialsAreNamespaceScoped(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example"
	s.Cfg.SandboxRegistryPushFile = filepath.Join(t.TempDir(), "push.json")
	if err := os.WriteFile(s.Cfg.SandboxRegistryPushFile, []byte(`{"acme":{"username":"publisher","password":"credential"},"other":{"username":"other","password":"unrelated"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	token := testNamespaceJWT(t, s, "publisher", "acme")
	call := func(namespace, registry string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost,
			"/client/v4/accounts/"+namespace+"/containers/registries/"+registry+"/credentials", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		s.AdminHandler().ServeHTTP(rr, req)
		return rr
	}
	response := call("acme", "registry.example")
	var body struct {
		Success bool
		Result  map[string]string
	}
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &body) != nil ||
		!body.Success || body.Result["username"] != "publisher" || body.Result["password"] != "credential" ||
		response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("credential response has unexpected status or envelope: %d", response.Code)
	}
	for _, target := range [][2]string{{"acme", "another.example"}, {"other", "registry.example"}} {
		response := call(target[0], target[1])
		if response.Code != http.StatusForbidden || strings.Contains(response.Body.String(), "unrelated") {
			t.Fatalf("credential scope check failed for %v: %d", target, response.Code)
		}
	}
}

func TestWranglerContainerApplicationsAreVisibleOnlyInTheirNamespace(t *testing.T) {
	s := newControlServer(t)
	containers := []control.ContainerConfig{{
		Name: "sandbox-minimal", ClassName: "Sandbox", Images: map[string]string{"sandbox": "registry.example/test/image:" + strings.Repeat("a", 64)},
	}}
	for _, ns := range []string{"acme", "other"} {
		if _, err := s.Control.CreateApp(t.Context(), ns, "admin"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Control.Deploy(t.Context(), ns, "test", control.DeploySpec{
			BundleSHA: "test", Containers: containers,
			Bindings: []control.Binding{{Type: "do", Name: "SANDBOX", ID: "Sandbox"}},
		}, "admin"); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/client/v4/accounts/acme/containers/dash/applications", nil)
	req.Header.Set("Authorization", "Bearer "+testNamespaceJWT(t, s, "publisher", "acme"))
	res := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(res, req)
	var body struct {
		Success bool
		Result  []struct{ ID, Name string }
	}
	if res.Code != 200 || json.Unmarshal(res.Body.Bytes(), &body) != nil || !body.Success ||
		len(body.Result) != 1 || body.Result[0].Name != "sandbox-minimal" || len(body.Result[0].ID) != 32 {
		t.Fatalf("unexpected response: %d %s", res.Code, res.Body.String())
	}
}

func TestRegistryManagementTagAndNamespace(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example"
	s.Cfg.SandboxRegistryPushFile = filepath.Join(t.TempDir(), "push.json")
	if err := os.WriteFile(s.Cfg.SandboxRegistryPushFile, []byte(`{"acme":{"username":"publisher","password":"credential"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	var deletes int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/_catalog":
			writeJSON(w, 200, map[string]any{"repositories": []string{"acme/image", "other/image"}})
		case r.URL.Path == "/v2/acme/image/tags/list":
			writeJSON(w, 200, map[string]any{"tags": []string{"release"}})
		case r.Method == http.MethodHead:
			w.Header().Set("Docker-Content-Digest", "sha256:"+strings.Repeat("a", 64))
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/acme/image/manifests/release":
			deletes++
			w.WriteHeader(202)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	s.Cfg.SandboxRegistryUpstream = upstream.URL
	s.Cfg.SandboxRegistryUntag = true
	mint := httptest.NewRequest(http.MethodPost, "/client/v4/accounts/acme/containers/registries/registry.example/credentials", strings.NewReader(`{"expiration_minutes":5,"permissions":["pull","push"]}`))
	mint.Header.Set("Authorization", "Bearer "+testNamespaceJWT(t, s, "test", "acme"))
	response := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(response, mint)
	var wire struct{ Result struct{ Password string } }
	if err := json.Unmarshal(response.Body.Bytes(), &wire); err != nil || wire.Result.Password == "" || wire.Result.Password == "credential" {
		t.Fatal("expected bounded image management token")
	}
	call := func(method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "https://registry.example"+path, nil)
		req.SetBasicAuth("v1", wire.Result.Password)
		res := httptest.NewRecorder()
		s.AdminHandler().ServeHTTP(res, req)
		return res
	}
	catalog := call(http.MethodGet, "/v2/_catalog?tags=true")
	if catalog.Code != 200 || !strings.Contains(catalog.Body.String(), "acme/image") || strings.Contains(catalog.Body.String(), "other/image") {
		t.Fatalf("unexpected catalog: %d %s", catalog.Code, catalog.Body.String())
	}
	if res := call(http.MethodDelete, "/v2/other/image/manifests/release"); res.Code != 403 {
		t.Fatalf("cross-namespace delete = %d", res.Code)
	}
	if res := call(http.MethodDelete, "/v2/acme/image/manifests/release"); res.Code != 202 || deletes != 1 {
		t.Fatalf("untag = %d, upstream deletes=%d", res.Code, deletes)
	}
	if _, err := s.Control.CreateApp(t.Context(), "acme", "admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Control.Deploy(t.Context(), "acme", "sandbox", control.DeploySpec{
		BundleSHA: "older", Bindings: []control.Binding{{Type: "do", Name: "SANDBOX", ID: "Sandbox"}},
		Containers: []control.ContainerConfig{{ClassName: "Sandbox", Images: map[string]string{
			"sandbox": "registry.example/acme/image@sha256:" + strings.Repeat("a", 64),
		}}},
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Control.Deploy(t.Context(), "acme", "sandbox", control.DeploySpec{BundleSHA: "current"}, "admin"); err != nil {
		t.Fatal(err)
	}
	if res := call(http.MethodDelete, "/v2/acme/image/manifests/release"); res.Code != 409 || deletes != 1 {
		t.Fatalf("retained-version guard = %d, upstream deletes=%d", res.Code, deletes)
	}
}

func TestWranglerManagedRegistryTemporaryTransferCredentials(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example"
	s.Cfg.SandboxRegistryPushFile = filepath.Join(t.TempDir(), "push.json")
	if err := os.WriteFile(s.Cfg.SandboxRegistryPushFile, []byte(`{"acme":{"username":"publisher","password":"upstream-password"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != "publisher" || password != "upstream-password" {
			t.Error("upstream did not receive its own credentials")
		}
		if r.URL.Query().Get("from") == "other/image" {
			t.Error("upstream received an unauthorized mount source")
		}
		if r.Method == http.MethodPost && r.URL.Query().Get("mount") != "" {
			w.WriteHeader(http.StatusCreated)
			return
		}
		if r.Method == http.MethodPost && r.URL.Query().Get("fallback") == "yes" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	s.Cfg.SandboxRegistryUpstream = upstream.URL
	handler := s.AdminHandler()
	token := testNamespaceJWT(t, s, "publisher", "acme")
	mint := func(permissions string) sandboxRegistryCredential {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/client/v4/accounts/acme/containers/registries/registry.example/credentials",
			strings.NewReader(`{"expiration_minutes":15,"permissions":`+permissions+`}`))
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		var wire struct{ Result sandboxRegistryCredential }
		if err := json.Unmarshal(res.Body.Bytes(), &wire); err != nil || res.Code != 200 ||
			wire.Result.Username != "v1" || !strings.HasPrefix(wire.Result.Password, registryManagementPrefix) {
			t.Fatalf("expected a temporary gateway credential, status %d", res.Code)
		}
		return wire.Result
	}
	pull, push := mint(`["pull"]`), mint(`["pull","push"]`)
	expired, err := s.mintSandboxRegistryToken(registryManagementGrant{Namespace: "acme", Pull: true}, -time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		credential   sandboxRegistryCredential
		status       int
	}{
		{http.MethodGet, "/v2/", pull, 200},
		{http.MethodGet, "/v2/", sandboxRegistryCredential{Username: "v1", Password: expired}, 401},
		{http.MethodHead, "/v2/acme/image/manifests/latest", pull, 200},
		{http.MethodPatch, "/v2/acme/image/blobs/uploads/upload-id", pull, 403},
		{http.MethodPost, "/v2/acme/image/blobs/uploads/", push, 200},
		{http.MethodHead, "/v2/other/image/manifests/latest", push, 403},
		{http.MethodPost, "/v2/acme/image/blobs/uploads/?mount=sha256:abc&from=other/image&fallback=yes", push, 202},
		{http.MethodPost, "/v2/acme/image/blobs/uploads/?mount=sha256:abc&from=acme/source", push, 201},
		{http.MethodPost, "/v2/other/image/blobs/uploads/?mount=sha256:abc&from=acme/source", push, 403},
	} {
		req := httptest.NewRequest(tc.method, "https://registry.example"+tc.path, nil)
		req.SetBasicAuth(tc.credential.Username, tc.credential.Password)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != tc.status {
			t.Errorf("%s %s got %d, want %d", tc.method, tc.path, res.Code, tc.status)
		}
	}
}

func TestWranglerListsManagedRegistryForOwnNamespace(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example"
	s.Cfg.SandboxRegistryPushFile = filepath.Join(t.TempDir(), "push.json")
	if err := os.WriteFile(s.Cfg.SandboxRegistryPushFile, []byte(`{"acme":{"username":"publisher","password":"upstream-password"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ ns, want string }{
		{"acme", `[{"domain":"registry.example","is_public":false}]`},
		{"other", `[]`},
	} {
		req := httptest.NewRequest(http.MethodGet, "/client/v4/accounts/"+tc.ns+"/containers/registries", nil)
		req.Header.Set("Authorization", "Bearer "+testNamespaceJWT(t, s, "publisher", tc.ns))
		res := httptest.NewRecorder()
		s.AdminHandler().ServeHTTP(res, req)
		var wire struct{ Result json.RawMessage }
		if err := json.Unmarshal(res.Body.Bytes(), &wire); err != nil || res.Code != 200 || string(wire.Result) != tc.want {
			t.Fatalf("namespace %s: expected public registry information, status %d", tc.ns, res.Code)
		}
	}
}

func TestNativeSandboxDeployRequiresManagedImage(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.SandboxRegistryHost = "registry.example"
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("image policy rejection reached OpenSandbox")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(provider.Close)
	s.Cfg.SandboxPrepareURL = provider.URL
	s.Cfg.SandboxPrepareKey = "test"
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	sha, err := putTestBundle(s, "native-sandbox-image")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Control.GrantBundle(t.Context(), "acme", sha, "test"); err != nil {
		t.Fatal(err)
	}
	body := `{"namespace":"acme","worker":"sandbox-review","bundle_sha":"` + sha + `","bindings":[{"type":"do","name":"SANDBOX","id":"Sandbox"}],"containers":[{"class_name":"Sandbox","images":{"sandbox":"registry.example/acme/sandbox:latest"}}]}`
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/control/deploy", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testNamespaceJWT(t, s, "publisher", "acme"))
	w := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "container_image_not_ready") {
		t.Fatalf("unverified managed image: %d %s", w.Code, w.Body)
	}
}
