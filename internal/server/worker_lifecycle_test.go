package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/control"
)

func TestWorkerLifecycleUsesExactVersionAndLeavesActiveWorker(t *testing.T) {
	s, token := scopedServer(t, "acme")
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "ops"); err != nil {
		t.Fatal(err)
	}
	if err := s.Control.PutSecret(ctx, "acme", "api", "SECRET", []byte("old"), "ops"); err != nil {
		t.Fatal(err)
	}
	active, err := s.Control.Deploy(ctx, "acme", "api", control.DeploySpec{
		BundleSHA: strings.Repeat("a", 64), Crons: []string{"* * * * *"},
	}, "ops")
	if err != nil {
		t.Fatal(err)
	}
	staged, err := s.Control.Deploy(ctx, "acme", "api", control.DeploySpec{
		StageOnly: true, BundleSHA: strings.Repeat("b", 64), Crons: []string{"0 1 * * *"},
		Vars: map[string]string{"VERSION": "new"},
	}, "ops")
	if err != nil {
		t.Fatal(err)
	}
	secret := "new"
	version, err := s.Control.StageSecretChanges(ctx, "acme", "api", map[string]*string{"SECRET": &secret}, "ops")
	if err != nil {
		t.Fatal(err)
	}
	type dispatch struct {
		Namespace string            `json:"namespace"`
		Worker    string            `json:"worker"`
		Version   int               `json:"version"`
		BundleSHA string            `json:"bundle_sha"`
		StorageID string            `json:"storage_id"`
		URL       string            `json:"url"`
		Method    string            `json:"method"`
		Vars      map[string]string `json:"vars"`
		Headers   map[string]string `json:"headers"`
	}
	var calls atomic.Int32
	received := make(chan dispatch, 4)
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/services/fetch" || bearertoken.VerifyInternal(r.Header, s.Cfg.TokenDispatch, "dispatch", time.Now()) != nil {
			t.Error("invalid internal dispatch path or authorization")
		}
		var body dispatch
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		received <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{\"status\":\"completed\"}"))
	}))
	defer runtime.Close()
	s.Cfg.DispatchURL = runtime.URL
	const capability = "/v1/control/worker/lifecycle?namespace=acme"
	for _, check := range []struct {
		path, bearer string
		status       int
	}{
		{capability, token, 200},
		{capability, "", 401},
		{strings.Replace(capability, "acme", "other", 1), token, 403},
	} {
		resp := adminTokenDo(t, s, http.MethodGet, check.path, check.bearer, "")
		if resp.Code != check.status || (resp.Code == 200 && !strings.Contains(resp.Body.String(), `"protocol":1`)) {
			t.Fatalf("unexpected capability response: %d %s", resp.Code, resp.Body.String())
		}
	}
	body := map[string]any{"version": version, "bundle_sha": staged.BundleSHA, "storage_id": staged.StorageID, "event": "upgrade", "context": "signed-context", "request_id": "request-one"}
	const path = "/v1/control/worker/lifecycle?namespace=acme&worker=api"
	check := func(target, bearer string, data map[string]any, expected int) {
		t.Helper()
		encoded, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}
		rr := adminTokenDo(t, s, http.MethodPost, target, bearer, string(encoded))
		if rr.Code != expected {
			t.Fatalf("got %d, want %d: %s", rr.Code, expected, rr.Body.String())
		}
		if expected == 200 && rr.Body.String() != "{\"status\":\"completed\"}" {
			t.Fatalf("unexpected receipt %q", rr.Body.String())
		}
	}
	check(path, "", body, 401)
	check(strings.Replace(path, "acme", "other", 1), token, body, 403)
	body["version"] = 0
	check(path, token, body, 400)
	body["version"] = version
	body["event"] = "fetch"
	check(path, token, body, 400)
	body["event"] = "upgrade"
	body["bundle_sha"] = active.BundleSHA
	check(path, token, body, 409)
	body["bundle_sha"] = staged.BundleSHA
	body["storage_id"] = "wrong-storage"
	check(path, token, body, 409)
	body["storage_id"] = staged.StorageID
	if calls.Load() != 0 {
		t.Fatal("invalid requests reached the user runtime")
	}
	check(path, token, body, 200)
	got := <-received
	if got.Namespace != "acme" || got.Worker != "api" || got.Version != version || got.BundleSHA != staged.BundleSHA ||
		got.StorageID == "" || got.StorageID != active.StorageID || got.Method != "POST" ||
		!strings.HasSuffix(got.URL, "/__plugin/lifecycle/upgrade") || got.Vars["VERSION"] != "new" || got.Vars["SECRET"] != "new" ||
		got.Headers["x-vwork-plugin-context"] != "signed-context" || got.Headers["x-request-id"] != "request-one" {
		t.Fatal("dispatch did not carry the exact staged version and context")
	}
	view, found, err := s.Control.WorkerEnv(ctx, "acme", "api")
	if err != nil || !found || view.Version != active.Number || view.BundleSHA != active.BundleSHA || calls.Load() != 1 {
		t.Fatal("the internal dispatch changed the active worker or executed more than once")
	}
	if err := s.Control.DeleteWorker(ctx, "acme", "api", "ops"); err != nil {
		t.Fatal(err)
	}
	check(path, token, body, 409)
	if calls.Load() != 1 {
		t.Fatal("retired Worker was invoked")
	}
}
