package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
)

func TestAcceptanceIndependentKVExpiryAndWriters(t *testing.T) {
	s := newScopeServer(t)
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "fixture"); err != nil {
		t.Fatal(err)
	}
	resource, err := s.Control.CreateCellResourceWithScope(ctx, "acme", "kv", "fixture", "", nil, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	scope, err := cell.ParseScope(resource.Scope)
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	token := rawIssuerJWT(t, s, "issuer/acme", "issuer/acme", bearertoken.Claims{Type: "namespace", Namespaces: []string{"acme"}})
	h := s.AdminHandler()
	path := dashboardPath + "kv/edit?ns=acme&name=" + resource.ID + "&key="
	readRev := func(key string) string {
		t.Helper()
		res := do(t, h, http.MethodGet, path+key, token, nil)
		var got struct{ Revision string }
		if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil || res.Code != 200 || got.Revision == "" {
			t.Fatalf("snapshot status=%d body=%s error=%v", res.Code, res.Body, err)
		}
		return got.Revision
	}
	patch := func(key, revision, value string, clear bool) int {
		fields := fmt.Sprintf(`{"revision":%q,"value":%q`, revision, value)
		if clear {
			fields += `,"ttl_seconds":0`
		}
		req := httptest.NewRequest(http.MethodPatch, path+key, strings.NewReader(fields+"}"))
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		return res.Code
	}
	reader, err := cellstore.Open(c.Path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	const metadata = ` { "nested": [9223372036854775807, null] } `
	expiry := time.Now().Add(time.Hour).Truncate(time.Second).UnixMilli() + 417
	if err := c.PutOpts(ctx, "race", []byte("orig"), []byte(metadata), expiry); err != nil {
		t.Fatal(err)
	}
	rev := readRev("race")
	var ready sync.WaitGroup
	start := make(chan struct{})
	codes := make(chan int, 12)
	for i := range 12 {
		ready.Add(1)
		go func() {
			ready.Done()
			<-start
			codes <- patch("race", rev, fmt.Sprint("v-", i), false)
		}()
	}
	ready.Wait()
	close(start)
	counts := map[int]int{}
	for range 12 {
		counts[<-codes]++
	}
	if counts[200] != 1 || counts[409] != 11 {
		t.Fatalf("unexpected concurrent response tally: %v", counts)
	}
	var value, meta string
	var expires int64
	if err := reader.QueryRow(`SELECT value,meta,expires_ms FROM _cf_kv WHERE key='race'`).Scan(&value, &meta, &expires); err != nil || !strings.HasPrefix(value, "v-") || meta != metadata || expires != expiry {
		t.Fatalf("ordinary SQLite readback: %q %q %d %v", value, meta, expires, err)
	}
	nowExpiry := time.Now().Add(550 * time.Millisecond).UnixMilli()
	if err := c.PutOpts(ctx, "timed", []byte("original"), []byte(metadata), nowExpiry); err != nil {
		t.Fatal(err)
	}
	timedRev := readRev("timed")
	time.Sleep(time.Until(time.UnixMilli(nowExpiry)) + 10*time.Millisecond)
	if code := patch("timed", timedRev, "attempted", true); code != 409 {
		t.Fatalf("expiry clear got %d", code)
	}
	if err := reader.QueryRow(`SELECT value,meta,expires_ms FROM _cf_kv WHERE key='timed'`).Scan(&value, &meta, &expires); err != nil || value != "original" || meta != metadata || expires != nowExpiry {
		t.Fatalf("expired stored value changed unexpectedly: %q %q %d %v", value, meta, expires, err)
	}
	t.Logf("concurrent statuses %v; exact metadata/TTL +417ms; naturally elapsed TTL clear got 409; physical row preserved", counts)
}
