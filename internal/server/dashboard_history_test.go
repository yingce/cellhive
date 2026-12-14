package server

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
)

func TestDashboardDOHistoryExportsSameArchive(t *testing.T) {
	s, _ := newTestServer(t)
	s.Cfg.D1PITR = true
	ctx := t.Context()
	_, _ = nativeTransferTarget(t, s, "Counter", "user/one")
	version, err := s.Control.Deploy(ctx, "acme", "worker", control.DeploySpec{
		BundleSHA: "dashboard-test", Bindings: []control.Binding{{Type: "do", Name: "COUNTER", ID: "Counter"}},
	}, "test")
	if err != nil {
		t.Fatal(err)
	}
	sc, shard := nativeTransferTarget(t, s, "Counter", "user/one")
	runtime := &owner.Manager{B: s.Bucket, NodeID: "do-test", Session: "do-1", Role: cell.RoleDORuntime, OwnerTTL: time.Minute}
	o, err := runtime.Claim(ctx, shard, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "source.sqlite")
	db, err := cellstore.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE counter(value TEXT); INSERT INTO counter VALUES ('historical')"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source.ltx")
	if _, err := EncodeOfflineSnapshot(ctx, source, path, 1); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Replica.Append(ctx, sc, o.Epoch, raw); err != nil {
		t.Fatal(err)
	}
	admin := s.AdminHandler()
	old := doPITRPath + "enable?scope=" + url.QueryEscape(sc.String())
	if rr := adminDo(t, admin, "POST", old, "admin-tok", ""); rr.Code != 200 {
		t.Fatalf("could not seed legacy archive %d: %s", rr.Code, rr.Body)
	}
	q := url.Values{"namespace": {"acme"}, "worker": {"worker"}, "storage_class": {"Counter"}, "id": {"user/one"}, "storage_id": {version.StorageID}}
	query := "?" + q.Encode()
	points := dashboardPath + "do/history/points" + query
	foreign := testNamespaceJWT(t, s, "foreign", "other")
	if rr := adminDo(t, admin, "GET", points, foreign, ""); rr.Code != 403 {
		t.Fatalf("foreign archive status %d: %s", rr.Code, rr.Body)
	}
	rr := adminDo(t, admin, "GET", points, "admin-tok", "")
	var result struct{ Points []pitr.Point }
	if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &result) != nil || len(result.Points) != 1 {
		t.Fatalf("history points %d: %s", rr.Code, rr.Body)
	}
	request := `{"bookmark":"` + result.Points[0].Bookmark + `"}`
	download := adminDo(t, admin, "POST", dashboardPath+"do/history/export"+query, "admin-tok", request)
	if download.Code != 200 {
		t.Fatalf("history export %d: %s", download.Code, download.Body)
	}
	restored := filepath.Join(dir, "download.sqlite")
	if err := os.WriteFile(restored, download.Body.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	reopened, err := cellstore.Open(restored)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var got string
	if err := reopened.QueryRow("SELECT value FROM counter").Scan(&got); err != nil || got != "historical" {
		t.Fatalf("downloaded SQLite read = %q, %v", got, err)
	}
}
