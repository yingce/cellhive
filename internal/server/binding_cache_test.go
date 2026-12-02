package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/owner"
	"cellhive/internal/scopedtoken"
)

func TestVersionlessCellAuthorizationReusesBindingCache(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.BindingCacheTTL = time.Minute
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResource(t.Context(), "acme", "d1", "database", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	claims := scopedtoken.Claims{Namespace: "acme", Kind: "d1", Name: "DB", Resource: resource.ID}
	req := httptest.NewRequest(http.MethodPost, "/v1/d1/query?db="+resource.ID, nil)
	if id, ok := s.authorizeBinding(httptest.NewRecorder(), req, "d1", claims); !ok || id != resource.Scope {
		t.Fatalf("resolved %q, %v", id, ok)
	}
	if cached := s.bindCache["acme|d1|"+resource.ID]; !cached.ok || cached.id != resource.Scope {
		t.Fatalf("fixed ID authorization was not cached: %+v", cached)
	}
	s.invalidateBindings("acme")
	if _, ok := s.bindCache["acme|d1|"+resource.ID]; ok {
		t.Fatal("namespace invalidation retained a cached D1 binding")
	}
}

type delayedBindingOwnerGet struct {
	bucket.Bucket
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (b *delayedBindingOwnerGet) Get(ctx context.Context, key string) ([]byte, string, error) {
	data, etag, err := b.Bucket.Get(ctx, key)
	if key == owner.Key(control.Scope()) {
		b.once.Do(func() { close(b.started); <-b.release })
	}
	return data, etag, err
}

func TestBindingInvalidationRejectsInFlightRefresh(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.BindingCacheTTL = time.Second
	s.Owner = &owner.Manager{B: s.Bucket, NodeID: s.Cfg.NodeID, Session: "binding-race", Role: cell.RoleCellAgent, OwnerTTL: 10 * time.Second}
	if _, err := s.Control.CreateApp(t.Context(), "acme", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Control.CreateResource(t.Context(), "acme", "kv", "KV", "main", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Owner.Claim(t.Context(), control.Scope(), time.Now()); err != nil {
		t.Fatal(err)
	}
	b := &delayedBindingOwnerGet{Bucket: s.Bucket, started: make(chan struct{}), release: make(chan struct{})}
	s.Owner.B = b
	done := make(chan error, 1)
	go func() { _, _, err := s.refreshBindingInfo(t.Context(), "acme", "kv", "KV"); done <- err }()
	<-b.started
	s.invalidateBindings("acme")
	close(b.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s.bindMu.Lock()
	_, cached := s.bindCache["acme|kv|KV"]
	s.bindMu.Unlock()
	if cached {
		t.Fatal("pre-invalidation binding refresh repopulated the cache")
	}
}

// TestBindingCache verifies the scoped-token binding cache stores positive and
// negative results, is dropped by control-plane invalidation, and is disabled
// when the TTL is zero.
func TestBindingCache(t *testing.T) {
	s := newScopeServer(t)
	s.Cfg.BindingCacheTTL = time.Minute
	ctx := context.Background()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatalf("create app: %v", err)
	}
	if _, err := s.Control.CreateResource(ctx, "acme", "kv", "KV", "default", "test"); err != nil {
		t.Fatalf("create resource: %v", err)
	}

	ok, err := s.bindingAllowed(ctx, "acme", "kv", "KV")
	if err != nil || !ok {
		t.Fatalf("bindingAllowed = %v, %v; want true", ok, err)
	}
	// A negative result is cached too.
	if ok, err := s.bindingAllowed(ctx, "acme", "d1", "DB"); err != nil || ok {
		t.Fatalf("missing binding = %v, %v; want false", ok, err)
	}
	s.bindMu.Lock()
	n := len(s.bindCache)
	s.bindMu.Unlock()
	if n != 2 {
		t.Fatalf("cache entries = %d, want 2 (positive + negative)", n)
	}

	s.invalidateBindings("acme")
	s.bindMu.Lock()
	n = len(s.bindCache)
	s.bindMu.Unlock()
	if n != 0 {
		t.Fatalf("cache entries after invalidate = %d, want 0", n)
	}

	// TTL 0 disables caching (always reads through).
	s.Cfg.BindingCacheTTL = 0
	if ok, err := s.bindingAllowed(ctx, "acme", "kv", "KV"); err != nil || !ok {
		t.Fatalf("bindingAllowed (no cache) = %v, %v; want true", ok, err)
	}
	s.bindMu.Lock()
	n = len(s.bindCache)
	s.bindMu.Unlock()
	if n != 0 {
		t.Fatalf("cache entries with TTL=0 = %d, want 0", n)
	}
}

func TestBindingCheckUsesControlOwner(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ownerServer, ownerManager, ownerHTTP := newControlForwardServer(t, dir, "owner")
	followerServer, _, _ := newControlForwardServer(t, dir, "follower")
	ownerManager.Advertise = ownerHTTP.URL
	if _, err := ownerManager.Claim(ctx, control.Scope(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := ownerServer.Control.CreateApp(ctx, "probe", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := ownerServer.Control.CreateResource(ctx, "probe", "do", "COUNTER", "Counter", "test"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := followerServer.Control.Binding(ctx, "probe", "do", "COUNTER"); err != nil || ok {
		t.Fatalf("stale follower local binding = %v, %v; want absent", ok, err)
	}
	id, ok, err := followerServer.bindingFromOwner(ctx, "probe", "do", "COUNTER")
	if err != nil || !ok || id != "Counter" {
		t.Fatalf("owner binding = %q, %v, %v", id, ok, err)
	}
}

func TestRuntimeVersionBindingsReadControlOwner(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	primary, om, primaryHTTP := newControlForwardServer(t, dir, "primary")
	follower, _, _ := newControlForwardServer(t, dir, "follower")
	om.Advertise = primaryHTTP.URL
	if _, err := om.Claim(ctx, control.Scope(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Control.Deploy(ctx, "acme", "web", control.DeploySpec{
		BundleSHA: "sha", Vars: map[string]string{"RELEASE": "new"},
	}, "test"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := follower.Control.VersionEnv(ctx, "acme", "web", 1); err != nil || ok {
		t.Fatalf("follower unexpectedly has version 1: ok=%v err=%v", ok, err)
	}
	rr := do(t, follower.Handler(), http.MethodGet, "/v1/internal/worker/bindings?ns=acme&worker=web&version=1", "tok", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"RELEASE":"new"`) {
		t.Fatalf("runtime version lookup did not reach owner: status=%d body=%s", rr.Code, rr.Body.String())
	}
}
