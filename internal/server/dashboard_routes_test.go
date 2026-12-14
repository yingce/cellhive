package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"cellhive/internal/d1"
)

func TestDashboardBindingBoundary(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	for _, ns := range []string{"acme", "other"} {
		if _, err := s.Control.CreateApp(ctx, ns, "test"); err != nil {
			t.Fatal(err)
		}
	}
	db, err := s.Control.CreateD1Resource(ctx, "acme", "orders", "test")
	if err != nil {
		t.Fatal(err)
	}
	foreignDB, err := s.Control.CreateD1Resource(ctx, "other", "orders", "test")
	if err != nil {
		t.Fatal(err)
	}
	admin := s.AdminHandler()
	tenant := s.Handler()
	acme := testNamespaceJWT(t, s, "tester", "acme")
	binding := mint(t, s, "acme", "d1", db.ID)
	path := dashboardPath + "d1/query?ns=acme&db=" + db.ID
	sql := []byte(`{"sql":"SELECT 9223372036854775807 AS n, 1 AS n"}`)
	tests := []struct {
		name        string
		handler     http.Handler
		path, token string
		status      int
	}{
		{"namespace JWT", admin, path, acme, 200},
		{"scoped JWT cannot invoke dashboard", admin, path, binding, 401},
		{"dashboard path absent on tenant listener", tenant, path, acme, 404},
		{"foreign namespace", admin, dashboardPath + "d1/query?ns=other&db=" + foreignDB.ID, acme, 403},
		{"conflicting namespace", admin, path + "&namespace=other", acme, 403},
		{"foreign ID", admin, dashboardPath + "d1/query?ns=acme&db=" + foreignDB.ID, acme, 404},
		{"display name is not storage ID", admin, dashboardPath + "d1/query?ns=acme&db=orders", acme, 404},
		{"tenant query ignores format switch", tenant, "/v1/d1/query?ns=acme&db=" + db.ID + "&format=lossless", binding, 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := do(t, tt.handler, "POST", tt.path, tt.token, sql)
			if got.Code != tt.status {
				t.Fatalf("status = %d, want %d, %s", got.Code, tt.status, got.Body)
			}
			if tt.status == 200 {
				body := got.Body.String()
				if strings.HasPrefix(tt.path, dashboardPath) {
					if !strings.Contains(body, `"format":"lossless"`) || !strings.Contains(body, `"value":"9223372036854775807"`) {
						t.Fatalf("incorrect Dashboard result %s", body)
					}
				} else if strings.Contains(body, `"format":"lossless"`) || !strings.Contains(body, `[9223372036854775807,1]`) {
					t.Fatalf("tenant result changed %s", body)
				}
			}
		})
	}
}

func TestDashboardD1RowEditRollsBack(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	db, err := s.Control.CreateD1Resource(ctx, "acme", "orders", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.D1.Exec(ctx, "acme", db.ID, "CREATE TABLE invoices(id INTEGER PRIMARY KEY, state TEXT); INSERT INTO invoices VALUES(1, 'old'), (2, 'new');", nil); err != nil {
		t.Fatal(err)
	}
	path := dashboardPath + "d1/row-edit?ns=acme&db=" + db.ID
	acme := testNamespaceJWT(t, s, "tester", "acme")
	payload := []byte(`{"sql":"DELETE FROM invoices WHERE id>=?","params":[{"type":"integer","value":"1"}]}`)
	result := do(t, s.AdminHandler(), "POST", path, acme, payload)
	if result.Code != http.StatusConflict || !strings.Contains(result.Body.String(), "row_conflict") {
		t.Fatalf("conditional edit response = %d, %s", result.Code, result.Body)
	}
	query, err := s.D1.Query(ctx, "acme", db.ID, "SELECT id, state FROM invoices ORDER BY id", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(query.Rows)
	if string(got) != `[[1,"old"],[2,"new"]]` {
		t.Fatalf("writes after conflict: %s", got)
	}
	if _, err := s.D1.Batch(ctx, "acme", db.ID, []d1.Statement{{SQL: "DELETE FROM invoices WHERE id=99"}}); err != nil {
		t.Fatalf("ordinary batch must still accept a zero-row result: %v", err)
	}
}

func TestDashboardD1RowBatchBoundary(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	db, err := s.Control.CreateD1Resource(ctx, "acme", "orders", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.D1.Exec(ctx, "acme", db.ID, "CREATE TABLE edits(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO edits VALUES(1,'a'),(2,'b');", nil); err != nil {
		t.Fatal(err)
	}
	path := dashboardPath + "d1/row-batch?ns=acme&db=" + db.ID
	acme := testNamespaceJWT(t, s, "tester", "acme")
	binding := mint(t, s, "acme", "d1", db.ID)
	admin := s.AdminHandler()
	post := func(h http.Handler, token string, payload []byte, want int) {
		t.Helper()
		got := do(t, h, "POST", path, token, payload)
		if got.Code != want {
			t.Fatalf("status = %d, want %d: %s", got.Code, want, got.Body)
		}
	}
	valid := []byte(`{"statements":[{"sql":"DELETE FROM edits WHERE id=? AND val=?","params":[{"type":"integer","value":"1"},"a"]},{"sql":"DELETE FROM edits WHERE id=2 AND val='b'"}]}`)
	post(admin, binding, valid, 401)
	post(s.Handler(), acme, valid, 404)
	post(admin, acme, []byte(`{"statements":[]}`), 400)
	large := make([]d1.Statement, 26)
	wrapped, err := json.Marshal(d1BatchReq{Statements: large})
	if err != nil {
		t.Fatal(err)
	}
	post(admin, acme, wrapped, 400)
	stale := []byte(strings.Replace(string(valid), "val='b'", "val='stale'", 1))
	post(admin, acme, stale, 409)
	query, err := s.D1.Query(ctx, "acme", db.ID, "SELECT count(*) FROM edits", nil)
	if err != nil || len(query.Rows) != 1 || query.Rows[0][0] != int64(2) {
		t.Fatalf("partial delete after conflict: %+v %v", query, err)
	}
	post(admin, acme, valid, 200)
	query, err = s.D1.Query(ctx, "acme", db.ID, "SELECT count(*) FROM edits", nil)
	if err != nil || len(query.Rows) != 1 || query.Rows[0][0] != int64(0) {
		t.Fatalf("valid batch did not delete both: %+v %v", query, err)
	}
}
