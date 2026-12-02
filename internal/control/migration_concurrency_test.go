package control

import (
	"errors"
	"sync"
	"testing"
)

func TestFixedResourceDeleteAndAppPurge(t *testing.T) {
	ctx := t.Context()
	s := newStore(t, false)
	defer s.cs.Close()
	if _, err := s.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	fixed, err := s.CreateCellResource(ctx, "acme", "kv", "orders", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteResourceWithID(ctx, "acme", "kv", "orders", fixed.ID, "test"); err != nil {
		t.Fatal(err)
	}
	if _, allowed, err := s.Binding(ctx, "acme", "kv", fixed.ID); err != nil || allowed {
		t.Fatalf("revoked ID resolved = %v, %v", allowed, err)
	}
	replacement, err := s.CreateCellResource(ctx, "acme", "kv", "orders", nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	if err := s.PurgeAppRows(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResourceByID(ctx, "acme", "kv", replacement.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("purged resource lookup error = %v", err)
	}
}

func TestConcurrentColdSchema(t *testing.T) {
	s := newStore(t, false)
	defer s.cs.Close()
	start := make(chan struct{})
	errs := make(chan error, 40)
	var wg sync.WaitGroup
	for i := 0; i < cap(errs); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- s.EnsureSchema(t.Context())
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

func TestMigrateLegacyD1ResourceID(t *testing.T) {
	s := newStore(t, false)
	defer s.cs.Close()
	ctx := t.Context()
	c, err := s.cs.Cell(ctx, Scope())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.ExecContext(ctx, `
		CREATE TABLE resources(
			ns TEXT NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL,
			scope TEXT NOT NULL DEFAULT '', created_ms INTEGER NOT NULL,
			cfg_dek BLOB, cfg_nonce BLOB, cfg_ct BLOB,
			PRIMARY KEY (ns, kind, name)
		);
		INSERT INTO resources(ns,kind,name,scope,created_ms) VALUES
			('acme','d1','orders','acme/__d1__/orders',123),
			('other','d1','orders','other/__d1__/orders',456),
			('acme','kv','orders','acme/__kv__/orders',789)
	`); err != nil {
		t.Fatal(err)
	}
	assertIDs := func(s *Store) {
		t.Helper()
		for ns, created := range map[string]int64{"acme": 123, "other": 456} {
			r, err := s.D1ResourceByID(ctx, ns, "orders")
			if err != nil || r.ID != "orders" || r.Scope != ns+"/__d1__/orders" || r.CreatedMs != created {
				t.Fatalf("lookup %s: %+v, %v", ns, r, err)
			}
			var stored string
			if err := c.DB.QueryRowContext(ctx, `SELECT id FROM resources WHERE ns=? AND kind='d1' AND name='orders'`, ns).Scan(&stored); err != nil || stored != "orders" {
				t.Fatalf("stored %s ID = %q, error %v", ns, stored, err)
			}
		}
		var kvID string
		if err := c.DB.QueryRowContext(ctx, `SELECT id FROM resources WHERE ns='acme' AND kind='kv' AND name='orders'`).Scan(&kvID); err != nil || kvID != "orders" {
			t.Fatalf("KV ID backfill: %q, %v", kvID, err)
		}
	}
	assertIDs(s)
	fresh, err := s.CreateD1Resource(ctx, "acme", "fresh", "test")
	if err != nil {
		t.Fatal(err)
	}
	reopened := New(s.cs, nil)
	assertIDs(reopened)
	if got, err := reopened.D1ResourceByID(ctx, "acme", fresh.ID); err != nil || got != fresh {
		t.Fatalf("reopen changed the UUID registration: %+v, %v", got, err)
	}
}
