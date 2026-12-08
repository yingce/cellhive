package opensandbox

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCreateCarriesAttachmentAndDenyEgress(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "internal-key" || r.Method != "POST" || r.URL.Path != "/v1/sandboxes" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			Image         map[string]string
			Metadata      map[string]string
			NetworkPolicy map[string]string
			Entrypoint    []string
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Image["uri"] != "registry/image:tag" || body.Metadata["cellhive-attachment"] != "stable-scope" ||
			body.Metadata["cellhive-generation"] != "generation" || body.NetworkPolicy["defaultAction"] != "deny" ||
			len(body.Entrypoint) != 1 || body.Entrypoint[0] != "/example" {
			t.Errorf("request = %+v", body)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"sandbox-id","status":{"state":"Running"}}`))
	}))
	defer server.Close()
	client, err := New(server.URL+"/v1", "internal-key")
	if err != nil {
		t.Fatal(err)
	}
	sandbox, err := client.Create(t.Context(), CreateOptions{
		Image: "registry/image:tag", Attachment: "stable-scope", Generation: "generation",
		Entrypoint: []string{"/example"},
	})
	if err != nil || sandbox.ID != "sandbox-id" || sandbox.Status.State != "Running" {
		t.Fatalf("sandbox = %+v, err = %v", sandbox, err)
	}
}

func TestFindFiltersAndRejectsDuplicateAttachments(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("metadata") != "cellhive-attachment=stable-scope" || r.URL.Query().Get("pageSize") != "2" {
			t.Errorf("unexpected query %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"items":[{"id":"one"},{"id":"two"}]}`))
	}))
	defer server.Close()
	client, err := New(server.URL, "internal-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Find(t.Context(), "stable-scope"); !errors.Is(err, ErrAttachmentConflict) {
		t.Fatalf("err = %v", err)
	}
}

func TestDestroyDoesNotFollowRedirects(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("platform credential could reach redirected endpoint")
	}))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client, err := New(server.URL, "internal-key")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Destroy(t.Context(), "sandbox-id"); err == nil {
		t.Fatal("redirect accepted")
	}
}

func TestEndpointDefaultsToLifecycleScheme(t *testing.T) {
	for _, tc := range []struct {
		name, address, want string
		tls                 bool
	}{
		{"remote ingress", "runtime.example/route", "https://runtime.example/route", true},
		{"local bridge", "172.20.0.2:44772", "http://172.20.0.2:44772", false},
		{"explicit scheme", "http://runtime.example:44772", "http://runtime.example:44772", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(endpoint{Address: tc.address})
			})
			var server *httptest.Server
			if tc.tls {
				server = httptest.NewTLSServer(handler)
			} else {
				server = httptest.NewServer(handler)
			}
			defer server.Close()
			client, err := New(server.URL+"/v1", "internal-key")
			if err != nil {
				t.Fatal(err)
			}
			client.http.Transport = server.Client().Transport
			got, err := client.endpoint(t.Context(), "sandbox-id", "44772")
			if err != nil || got.Address != tc.want {
				t.Fatalf("endpoint = %q, err = %v, want %q", got.Address, err, tc.want)
			}
		})
	}
}
