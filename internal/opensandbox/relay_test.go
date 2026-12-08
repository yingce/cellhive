package opensandbox

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProvisionRelayUsesExecdPortAndKeepsProviderKeyOnControlPlane(t *testing.T) {
	data := []byte{0x7f, 'E', 'L', 'F'}
	var uploads int
	ready := false
	execdReady := false
	runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "" {
			t.Error("control key reached sandbox")
		}
		switch r.URL.Path {
		case "/ping":
			if !execdReady {
				execdReady = true
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		case "/files/upload":
			if !execdReady {
				t.Error("attempted bootstrap before execd startup")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			uploads++
			mp, err := r.MultipartReader()
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			part, err := mp.NextPart()
			if err != nil || part.FormName() != "metadata" || part.FileName() != "metadata.json" {
				t.Errorf("metadata part = %v, %v", part, err)
				w.WriteHeader(400)
				return
			}
			var meta struct {
				Mode int `json:"mode"`
			}
			mode := 700
			if uploads == 2 {
				mode = 600
			}
			if err := json.NewDecoder(part).Decode(&meta); err != nil || meta.Mode != mode {
				t.Errorf("invalid upload mode: %+v, %v", meta, err)
			}
			payload, err := mp.NextPart()
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			got, _ := io.ReadAll(payload)
			if uploads == 1 && !bytes.Equal(got, data) {
				t.Errorf("relay bytes = %q", got)
			}
			if uploads == 2 && (len(got) != 64 || bytes.Equal(got, []byte("provider-key"))) {
				t.Errorf("incorrect relay token")
			}
		case "/command":
			var cmd struct {
				Command    string `json:"command"`
				Background bool   `json:"background"`
			}
			if json.NewDecoder(r.Body).Decode(&cmd) != nil || !cmd.Background || !strings.Contains(cmd.Command, "8080") {
				t.Errorf("invalid bootstrap command %+v", cmd)
			}
			ready = true
		case "/ready":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				t.Error("missing process relay token")
			}
			if ready {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer runtime.Close()
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/sandboxes/sandbox-id/endpoints/44772", "/sandboxes/sandbox-id/endpoints/8080":
			_ = json.NewEncoder(w).Encode(map[string]string{"endpoint": strings.TrimPrefix(runtime.URL, "http://")})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer control.Close()
	client, err := New(control.URL, "provider-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.PrepareRelay(t.Context(), "sandbox-id", data); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PrepareRelay(t.Context(), "sandbox-id", data); err != nil {
		t.Fatal(err)
	}
	if uploads != 2 {
		t.Errorf("uploaded %d files", uploads)
	}
}
