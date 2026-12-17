package server

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"testing"

	"cellhive/internal/artifacts"
	"cellhive/internal/control"
)

func TestIncrementalAssetBatch(t *testing.T) {
	s, jwt := scopedServer(t, "acme")
	ctx := t.Context()
	if _, err := s.Control.CreateApp(ctx, "acme", "test"); err != nil {
		t.Fatal(err)
	}
	h := s.AdminHandler()
	file := func(content string) artifacts.File {
		return artifacts.File{SHA256: artifacts.Hash([]byte(content)), Size: int64(len(content))}
	}
	upload := func(ns string, manifest map[string]artifacts.File, blobs map[string]string, want int) string {
		t.Helper()
		token := artifacts.ManifestToken(manifest)
		var body bytes.Buffer
		z := zip.NewWriter(&body)
		add := func(name string, data []byte) {
			w, err := z.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = w.Write(data); err != nil {
				t.Fatal(err)
			}
		}
		meta, _ := json.Marshal(manifest)
		add("batch.json", meta)
		for sha, value := range blobs {
			add(sha, []byte(value))
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		rr := adminDo(t, h, "POST", "/v1/control/assets/batch?namespace="+ns+"&worker=web&token="+token, jwt, body.String())
		if rr.Code != want {
			t.Fatalf("batch %d: %s", rr.Code, rr.Body.String())
		}
		return token
	}
	activate := func(token string, m map[string]artifacts.File) {
		t.Helper()
		if err := s.artifactStore().Seal(ctx, "acme", "web", token, m); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Control.Deploy(ctx, "acme", "web", control.DeploySpec{BundleSHA: "code", AssetsSHA: token}, "test"); err != nil {
			t.Fatal(err)
		}
	}
	first := map[string]artifacts.File{"a": file("old"), "b": file("keep"), "copy": file("keep")}
	upload("other", first, nil, 403)
	upload("acme", first, nil, 409)
	upload("acme", first, map[string]string{file("old").SHA256: "new"}, 400)
	t1 := upload("acme", first, map[string]string{file("old").SHA256: "old", file("keep").SHA256: "keep"}, 200)
	activate(t1, first)
	rr := adminDo(t, h, "GET", "/v1/control/releases?namespace=acme&worker=web&asset_manifest=1", jwt, "")
	var inventory struct {
		Token      string
		Manifest   map[string]artifacts.File
		Capability string `json:"asset_upload"`
	}
	if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &inventory) != nil || inventory.Token != t1 || inventory.Capability != "zip-v1" || len(inventory.Manifest) != 3 {
		t.Fatal(rr.Body.String())
	}
	second := map[string]artifacts.File{"a": file("new"), "renamed": file("keep")}
	t2 := upload("acme", second, map[string]string{file("new").SHA256: "new"}, 200)
	activate(t2, second)
	for _, want := range []struct{ token, path, data string }{{t1, "a", "old"}, {t2, "a", "new"}, {t2, "renamed", "keep"}} {
		data, err := s.artifactStore().GetAsset(ctx, "acme", "web", want.token, want.path)
		if err != nil || string(data) != want.data {
			t.Fatalf("bad asset at %s: %v", want.path, err)
		}
	}
	if _, err := s.artifactStore().GetAsset(ctx, "acme", "web", t2, "copy"); err == nil {
		t.Fatal("removed asset leaked")
	}
}
