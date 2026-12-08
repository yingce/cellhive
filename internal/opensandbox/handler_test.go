package opensandbox

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestAttachmentSerializesStartsAndRejectsStaleDestroy(t *testing.T) {
	var mu sync.Mutex
	var metadata map[string]string
	creates := 0
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method + " " + r.URL.Path {
		case "GET /sandboxes":
			items := []any{}
			if metadata != nil {
				items = append(items, map[string]any{"id": "current", "metadata": metadata, "status": map[string]string{"state": "Running"}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case "POST /sandboxes":
			creates++
			var req struct {
				Metadata map[string]string `json:"metadata"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			metadata = req.Metadata
			if label := metadata[attachmentLabel]; len(label) == 0 || len(label) > 63 {
				t.Errorf("attachment is not a valid OpenSandbox label: %q", label)
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"current","status":{"state":"Running"}}`))
		default:
			t.Errorf("stale attachment reached provider: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer control.Close()
	client, err := New(control.URL, "provider")
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{Client: client, Token: "runtime"}
	invoke := func(path, instance string) int {
		req := httptest.NewRequestWithContext(t.Context(), "POST", path, strings.NewReader(`{"image":"test:1"}`))
		req.Header.Set("Authorization", "Bearer runtime")
		req.Header.Set("X-CellHive-Attachment", "app/worker/class/object")
		req.Header.Set("X-CellHive-Instance", instance)
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		return res.Code
	}
	statuses := make(chan int, 2)
	for range 2 {
		go func() { statuses <- invoke("/start", "") }()
	}
	a, b := <-statuses, <-statuses
	if a+b != http.StatusOK+http.StatusConflict || a == b {
		t.Fatalf("parallel start returned %d, %d", a, b)
	}
	mu.Lock()
	gotCreates := creates
	mu.Unlock()
	if gotCreates != 1 {
		t.Fatalf("created %d sandboxes", gotCreates)
	}
	if status := invoke("/destroy", "superseded"); status != http.StatusConflict {
		t.Fatalf("stale destroy returned %d", status)
	}
}

func TestStartUsesCloudflareInstanceResources(t *testing.T) {
	for _, tc := range []struct {
		instance string
		cpu      string
		memory   string
	}{
		{"", "0.0625", "256Mi"},
		{"lite", "0.0625", "256Mi"},
		{"basic", "0.25", "1Gi"},
		{"standard-1", "0.5", "4Gi"},
		{"standard-2", "1", "6Gi"},
		{"standard-3", "2", "8Gi"},
		{"standard-4", "4", "12Gi"},
		{"unknown", "", ""},
	} {
		t.Run(tc.instance, func(t *testing.T) {
			control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"items":[]}`))
					return
				}
				if tc.cpu == "" {
					t.Error("invalid instance reached provider create")
				}
				var req struct {
					ResourceLimits map[string]string `json:"resourceLimits"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				if req.ResourceLimits["cpu"] != tc.cpu || req.ResourceLimits["memory"] != tc.memory {
					t.Errorf("provider limits = %v, want cpu=%s memory=%s", req.ResourceLimits, tc.cpu, tc.memory)
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"id":"sandbox-id","status":{"state":"Running"}}`))
			}))
			defer control.Close()
			client, err := New(control.URL, "provider")
			if err != nil {
				t.Fatal(err)
			}
			h := &Handler{Client: client, Token: "runtime"}
			req := httptest.NewRequestWithContext(t.Context(), "POST", "/start", strings.NewReader(`{"image":"test:1","instance":"`+tc.instance+`"}`))
			req.Header.Set("Authorization", "Bearer runtime")
			req.Header.Set("X-CellHive-Attachment", "app/worker/class/object")
			res := httptest.NewRecorder()
			h.ServeHTTP(res, req)
			want := http.StatusOK
			if tc.cpu == "" {
				want = http.StatusBadRequest
			}
			if res.Code != want {
				t.Errorf("status = %d, want %d", res.Code, want)
			}
		})
	}
}

func TestAttachmentDoesNotReconnectRemovedImage(t *testing.T) {
	var deleted, created atomic.Bool
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /sandboxes":
			items := []any{}
			if !deleted.Load() {
				items = append(items, map[string]any{
					"id": "old", "image": map[string]string{"uri": "repo:unrelated-tag"},
					"metadata": map[string]string{attachmentLabel: strings.TrimPrefix(r.URL.Query().Get("metadata"), attachmentLabel+"="), generationLabel: "generation", imageLabel: imageIdentity("repo:old")},
					"status":   map[string]string{"state": "Running"},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case "DELETE /sandboxes/old":
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "POST /sandboxes":
			created.Store(true)
			_, _ = w.Write([]byte(`{"id":"replacement","status":{"state":"Running"}}`))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(backend.Close)
	client, err := New(backend.URL, "provider")
	if err != nil {
		t.Fatal(err)
	}
	handler := &Handler{Client: client, Token: "runtime"}
	call := func(method, path, allowed string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(`{"image":"repo:new"}`))
		req.Header.Set("Authorization", "Bearer runtime")
		req.Header.Set("X-CellHive-Attachment", "scope")
		req.Header.Set("X-CellHive-Images", allowed)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w
	}
	if got := call("GET", "/status", `["repo:old","repo:new"]`); got.Code != 200 || !strings.Contains(got.Body.String(), `"id":"old"`) {
		t.Fatalf("matching instance did not reconnect: %d %s", got.Code, got.Body)
	}
	if got := call("GET", "/status", `["repo:new"]`); got.Code != 200 || !strings.Contains(got.Body.String(), `"id":""`) {
		t.Fatalf("removed image was reattached: %d %s", got.Code, got.Body)
	}
	if got := call("POST", "/start", `["repo:new"]`); got.Code != 200 || !deleted.Load() || !created.Load() {
		t.Fatalf("start did not replace old image: %d %s", got.Code, got.Body)
	}
}
