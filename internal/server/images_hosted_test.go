package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestHostedImagesFilteredListCanContinueAfterEmptyPage(t *testing.T) {
	ctx := t.Context()
	s := newControlServer(t)
	s.Cfg.BindingSigningKey = "test-signing-key"
	mustAdmin(t, s.AdminHandler(), http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	claimSeededScope(t, s, hostedScope("acme"))
	c, err := s.Store.Cell(ctx, hostedScope("acme"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.ExecContext(ctx, hostedSchema); err != nil {
		t.Fatal(err)
	}
	for i := range 101 {
		opt := `{"creator":"skip","metadata":{"album":"other"}}`
		if i == 100 {
			opt = `{"creator":"owner","metadata":{"album":"target"}}`
		}
		if _, err := c.DB.ExecContext(ctx, `INSERT INTO hosted_images(id,generation,body,created_ms,options)
			VALUES (?,?,x'01',?,?)`, fmt.Sprintf("photo-%03d", i), "gen", i+1, opt); err != nil {
			t.Fatal(err)
		}
	}
	list := func(cursor, order string) struct {
		Images       []hostedImage
		Cursor       string
		ListComplete bool
	} {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/v1/internal/images/hosted/list?ns=acme",
			bytes.NewBufferString(fmt.Sprintf(`{"limit":1,"creator":"owner","filter":{"metadata":{"album":"target"}},"cursor":%q,"sortOrder":%q}`, cursor, order)))
		r.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "internal"))
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		var result struct {
			Images       []hostedImage
			Cursor       string
			ListComplete bool
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != http.StatusOK {
			t.Fatalf("list = %d %s, err %v", w.Code, w.Body.String(), err)
		}
		return result
	}
	first := list("", "asc")
	if len(first.Images) != 0 || first.ListComplete || first.Cursor == "" {
		t.Fatalf("first page = %+v", first)
	}
	second := list(first.Cursor, "asc")
	if len(second.Images) != 1 || second.Images[0].ID != "photo-100" ||
		len(second.Images[0].VariantTickets) == 0 || !second.ListComplete {
		t.Fatalf("second page = %+v", second)
	}
	desc := list("", "desc")
	if len(desc.Images) != 1 || desc.Images[0].ID != "photo-100" || desc.ListComplete || desc.Cursor == "" {
		t.Fatalf("descending page = %+v", desc)
	}
	last := list(desc.Cursor, "desc")
	if len(last.Images) != 0 || !last.ListComplete {
		t.Fatalf("last page = %+v", last)
	}
}

func TestHostedImagesTicketIsolatedFromReplacement(t *testing.T) {
	s := newControlServer(t)
	s.Cfg.BindingSigningKey = "test-signing-key"
	mustAdmin(t, s.AdminHandler(), http.MethodPost, "/v1/control/app", `{"namespace":"acme"}`)
	var imageBody bytes.Buffer
	if err := png.Encode(&imageBody, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	const root = "/v1/internal/images/hosted/"
	handler := s.Handler()
	send := func(method, path string, body []byte, options string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, root+path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "internal"))
		if options != "" {
			r.Header.Set("X-CellHive-Hosted-Options", options)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	upload := func() {
		t.Helper()
		w := send("POST", "upload?ns=acme", imageBody.Bytes(), `{"id":"gallery/photo","requireSignedURLs":true}`)
		if w.Code != 200 {
			t.Fatalf("image upload = %d %s", w.Code, w.Body.String())
		}
	}
	upload()
	signed := send("POST", "signed?ns=acme&id=gallery%2Fphoto", []byte(`{"variant":"original"}`), "")
	var result struct{ Token string }
	if err := json.Unmarshal(signed.Body.Bytes(), &result); err != nil || signed.Code != 200 || result.Token == "" {
		t.Fatalf("signed URL = %d %s err=%v", signed.Code, signed.Body.String(), err)
	}
	path := "ticket?token=" + url.QueryEscape(result.Token)
	got := send("GET", path, nil, "")
	if got.Code != 200 || !bytes.Equal(got.Body.Bytes(), imageBody.Bytes()) {
		t.Fatalf("signed download = %d %s", got.Code, got.Body.String())
	}
	if w := send("POST", "delete?ns=acme&id=gallery%2Fphoto", nil, ""); w.Code != 200 || w.Body.String() != "true\n" {
		t.Fatalf("image delete = %d %s", w.Code, w.Body.String())
	}
	upload()
	if w := send("GET", path, nil, ""); w.Code != 404 {
		t.Fatalf("old ticket must not access the replacement: %d %s", w.Code, w.Body.String())
	}
	if w := send("GET", "ticket?token="+url.QueryEscape(result.Token+"x"), nil, ""); w.Code != 403 {
		t.Fatalf("modified ticket = %d %s", w.Code, w.Body.String())
	}
}
