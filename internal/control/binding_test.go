package control

import (
	"context"
	"testing"
)

func TestLegacyD1ScopeBindingRevocation(t *testing.T) {
	for _, tc := range []struct {
		name, scope    string
		alreadyRevoked bool
	}{
		{"orders", "acme/__d1__/orders", true},
		{"orders", "acme/__d1__/imported", false},
	} {
		t.Run(tc.scope, func(t *testing.T) {
			ctx := t.Context()
			s := newStore(t, false)
			if _, err := s.CreateApp(ctx, "acme", "test"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.CreateResource(ctx, "acme", "d1", tc.name, tc.scope, "test"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Deploy(ctx, "acme", "api", DeploySpec{
				BundleSHA: "deadbeef",
				Bindings:  []Binding{{Type: "d1", Name: "DB", ID: tc.scope}},
			}, "test"); err != nil {
				t.Fatal(err)
			}
			if id, ok, err := s.Binding(ctx, "acme", "d1", "DB"); err != nil || !ok || id != tc.scope {
				t.Fatalf("legacy binding = %q, %v, %v", id, ok, err)
			}
			if err := s.DeleteResource(ctx, "acme", "d1", tc.name, "test"); err != nil {
				t.Fatal(err)
			}
			if tc.alreadyRevoked {
				c, err := s.cell(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.DB.ExecContext(ctx, `DELETE FROM revoked_resources WHERE ns='acme' AND kind='d1' AND name=?`, tc.scope); err != nil {
					t.Fatal(err)
				}
			}
			if id, ok, err := s.Binding(ctx, "acme", "d1", "DB"); err != nil || ok {
				t.Fatalf("revoked legacy binding = %q, %v, %v", id, ok, err)
			}
			if _, err := s.CreateCellResource(ctx, "acme", "d1", tc.name, nil, "test"); err != nil {
				t.Fatal(err)
			}
			if id, ok, err := s.Binding(ctx, "acme", "d1", "DB"); err != nil || ok {
				t.Fatalf("same-name replacement restored old binding = %q, %v, %v", id, ok, err)
			}
		})
	}
}

// TestBindingResolvesResourceScope verifies a binding declaration resolves to
// its resource scope (the resource id used to name the backing cell).
func TestBindingResolvesResourceScope(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, false)
	if _, err := s.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatalf("app: %v", err)
	}
	if _, err := s.CreateResource(ctx, "acme", "kv", "KV", "sessions", "test"); err != nil {
		t.Fatalf("resource: %v", err)
	}
	id, ok, err := s.Binding(ctx, "acme", "kv", "KV")
	if err != nil || !ok || id != "sessions" {
		t.Fatalf("Binding = %q ok=%v err=%v, want sessions", id, ok, err)
	}
	if _, ok, _ := s.Binding(ctx, "acme", "kv", "NOPE"); ok {
		t.Fatalf("unknown binding reported as declared")
	}
	// A full cell scope string round-trips as declared.
	if _, err := s.CreateResource(ctx, "acme", "kv", "KV2", "acme/__kv__/main", "test"); err != nil {
		t.Fatalf("resource 2: %v", err)
	}
	if id, ok, _ := s.Binding(ctx, "acme", "kv", "KV2"); !ok || id != "acme/__kv__/main" {
		t.Fatalf("Binding KV2 = %q ok=%v, want acme/__kv__/main", id, ok)
	}
}

// TestBindingFromWorkerVersion verifies a binding declared by a deployed worker
// version resolves to the binding id (and reports a missing id as declared
// without one).
func TestBindingFromWorkerVersion(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, false)
	if _, err := s.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatalf("app: %v", err)
	}
	if _, err := s.Deploy(ctx, "acme", "api", DeploySpec{
		BundleSHA: "deadbeef",
		Bindings:  []Binding{{Type: "kv", Name: "SESSIONS", ID: "nskv123"}, {Type: "kv", Name: "NOID"}},
	}, "test"); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	if id, ok, err := s.Binding(ctx, "acme", "kv", "SESSIONS"); err != nil || !ok || id != "nskv123" {
		t.Fatalf("Binding SESSIONS = %q ok=%v err=%v, want nskv123", id, ok, err)
	}
	if id, ok, err := s.Binding(ctx, "acme", "kv", "NOID"); err != nil || !ok || id != "" {
		t.Fatalf("Binding NOID = %q ok=%v err=%v, want declared with empty id", id, ok, err)
	}
}
