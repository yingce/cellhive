package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/d1"
	"cellhive/internal/pitr"
)

func TestD1PITRDisabledRoutes(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.D1PITR = false
	h := s.AdminHandler()
	for _, route := range []struct{ method, path string }{
		{"GET", "points"},
		{"POST", "enable"},
		{"POST", "restore"},
	} {
		rr := adminDo(t, h, route.method, d1PITRPath+route.path+"?scope=acme/__d1__/db", "admin-tok", "")
		if rr.Code != 404 {
			t.Fatalf("disabled %s %s = %d: %s", route.method, route.path, rr.Code, rr.Body.String())
		}
	}
}

func TestD1PITRAdminScope(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.D1PITR = true
	h := s.AdminHandler()
	tenant := testNamespaceJWT(t, s, "tenant", "acme")
	path := "/v1/control/d1/pitr/points?scope=other/__d1__/db&namespace=acme"
	if rr := adminDo(t, h, "GET", path, tenant, ""); rr.Code != 403 {
		t.Fatalf("cross namespace = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := adminDo(t, h, "GET", path, "", ""); rr.Code != 401 {
		t.Fatalf("unauthenticated = %d", rr.Code)
	}
	path = "/v1/control/d1/pitr/points?scope=acme/__kv__/db"
	if rr := adminDo(t, h, "GET", path, tenant, ""); rr.Code != 400 {
		t.Fatalf("non D1 = %d", rr.Code)
	}
	path = "/v1/control/d1/pitr/points?scope=acme/__d1__/missing"
	if rr := adminDo(t, h, "GET", path, tenant, ""); rr.Code != 404 {
		t.Fatalf("missing incarnation = %d: %s", rr.Code, rr.Body.String())
	}
}

func TestD1PITRRestoreNewResource(t *testing.T) {
	ctx := t.Context()
	s, _ := newTestServer(t)
	s.Cfg.D1PITR = true
	s.Store.NativeSchema = true
	s.Control = control.New(s.Store, nil)
	if _, err := s.Owner.Claim(ctx, control.Scope(), time.Now()); err != nil {
		t.Fatal(err)
	}
	src, err := s.Control.CreateD1Resource(ctx, "acme", "sales", "test")
	if err != nil {
		t.Fatal(err)
	}
	sc, err := cell.ParseScope(src.Scope)
	if err != nil {
		t.Fatal(err)
	}
	sourceOwner, err := s.Owner.Claim(ctx, sc, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.DB.ExecContext(ctx, "CREATE TABLE sales(value TEXT); INSERT INTO sales VALUES ('old')"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	image, spool := filepath.Join(dir, "source.sqlite"), filepath.Join(dir, "snapshot.ltx")
	if err = c.Snapshot(ctx, image); err != nil {
		t.Fatal(err)
	}
	if _, err = EncodeOfflineSnapshot(ctx, image, spool, 1); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(spool)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Add(-time.Minute)
	s.PITRSync = func(ctx context.Context, scope cell.Scope) error {
		if scope != sc {
			t.Fatalf("wrong scope %v", scope)
		}
		_, err := pitr.New(s.Bucket).PublishOwned(ctx, sc, pitr.Authority{Manager: s.Owner, Scope: sc, Owner: sourceOwner}, [][]byte{raw}, start)
		return err
	}
	q := "?scope=" + url.QueryEscape(src.Scope)
	admin := s.AdminHandler()
	makeRequest := func(method, path, body string, want int) []byte {
		t.Helper()
		rr := adminDo(t, admin, method, d1PITRPath+path, "admin-tok", body)
		if rr.Code != want {
			t.Fatalf("%s %s = %d: %s", method, path, rr.Code, rr.Body.String())
		}
		return rr.Body.Bytes()
	}
	var point pitr.Point
	if err = json.Unmarshal(makeRequest("POST", "enable"+q, "", 200), &point); err != nil || point.Bookmark == "" {
		t.Fatal(point, err)
	}
	makeRequest("POST", "bookmark"+q, "", 200)
	makeRequest("GET", "bookmark"+q+"&bookmark="+point.Bookmark, "", 200)
	makeRequest("GET", "points"+q+"&limit=0", "", 400)
	makeRequest("GET", "points"+q+"&limit=1", "", 200)
	makeRequest("GET", "resolve"+q+"&at="+url.QueryEscape(start.Format(time.RFC3339Nano)), "", 200)
	makeRequest("GET", "resolve"+q+"&at="+url.QueryEscape(start.Add(-time.Second).Format(time.RFC3339Nano)), "", 404)
	if _, err = c.DB.ExecContext(ctx, "UPDATE sales SET value='new'"); err != nil {
		t.Fatal(err)
	}
	restore := func(name string, want int) []byte {
		return makeRequest("POST", "restore"+q, fmt.Sprintf(`{"bookmark":%q,"target_name":%q}`, point.Bookmark, name), want)
	}
	restore(src.Name, 409)
	var fresh control.Resource
	if err = json.Unmarshal(restore("historical-sales", 201), &fresh); err != nil || fresh.ID == "" || fresh.ID == src.ID {
		t.Fatal(fresh, err)
	}
	restore("historical-sales", 409)
	target, err := cell.ParseScope(fresh.Scope)
	if err != nil {
		t.Fatal(err)
	}
	o, _, err := s.Owner.Resolve(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	s.Store.RecoverVerified = (cellcapture.ImageRecovery{
		Replica: s.Replica, Replay: func(context.Context, cell.Scope) error { return nil }, Verify: func(context.Context, cell.Scope) error { return nil },
	}).Recover
	s.Capture = &cellcapture.Manager{Store: s.Store, Committer: s.CaptureCommitter(), AutoSnapshot: true, NativeCuts: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, o.Epoch, nil }}
	defer s.Capture.Stop()
	s.D1 = d1.New(s.Store)
	position, err := s.capturedWriteProof(ctx, target, func() error {
		_, e := s.D1.Exec(ctx, target.Namespace, target.ID, "INSERT INTO sales VALUES ('after restore')", nil)
		return e
	})
	if err != nil || position.TXID < 2 {
		t.Fatalf("post-restore proof %+v: %v", position, err)
	}
	pf, err := s.Replica.NewPageFetcher(ctx, target, o.Epoch)
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Close()
	path := filepath.Join(dir, "verified.sqlite")
	if _, err = pf.Materialize(ctx, path, nil); err != nil {
		t.Fatal(err)
	}
	db, err := cellstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var historical, current string
	if err = db.QueryRowContext(ctx, "SELECT group_concat(value,'|' ORDER BY rowid) FROM sales").Scan(&historical); err != nil {
		t.Fatal(err)
	}
	if err = c.DB.QueryRowContext(ctx, "SELECT value FROM sales").Scan(&current); err != nil {
		t.Fatal(err)
	}
	if historical != "old|after restore" || current != "new" {
		t.Fatalf("restored %q current %q", historical, current)
	}
}

func TestD1PITRRegistryInstallationFailure(t *testing.T) {
	s := newControlServer(t)
	ctx := t.Context()
	src, err := s.Control.CreateD1Resource(ctx, "acme", "source", "t")
	if err != nil {
		t.Fatal(err)
	}
	installErr := errors.New("staged image unavailable")
	_, err = s.Control.CreateRestoredD1(ctx, "acme", "copy", src.ID, "t", func(cell.Scope) error { return installErr })
	if !errors.Is(err, installErr) {
		t.Fatal(err)
	}
	if _, err := s.Control.GetResource(ctx, "acme", "d1", "copy"); !errors.Is(err, control.ErrNotFound) {
		t.Fatalf("failed install registered a database: %v", err)
	}
	if err = s.Control.DeleteD1Resource(ctx, "acme", src.Name, src.ID, "t"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Control.CreateD1Resource(ctx, "acme", src.Name, "t"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Control.CreateRestoredD1(ctx, "acme", "copy", src.ID, "t", func(cell.Scope) error { t.Fatal("installed from a retired ID"); return nil })
	if !errors.Is(err, control.ErrNotFound) {
		t.Fatal(err)
	}
}
