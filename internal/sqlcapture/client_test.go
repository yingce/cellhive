package sqlcapture

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"cellhive/internal/cell"
)

func TestPipelinedRetryPreservesRequestAfterFollowerFailure(t *testing.T) {
	bodies := make(chan string, 2)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("base") != "11" || r.URL.Query().Get("pipelined") != "1" {
			t.Errorf("unexpected query %s", r.URL.RawQuery)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		bodies <- string(body)
		if calls.Add(1) == 1 {
			http.Error(w, "follower timeout", 503)
			return
		}
		fmt.Fprint(w, `{"mode":"fleet","acked_by":"node2"}`)
	}))
	defer srv.Close()
	c := NewHTTPCommitter(srv.URL, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", []string{"node2"}, srv.Client())
	if err := <-c.CommitAsync(t.Context(), cell.Scope{Namespace: "n", Class: "C", ID: "x"}, 2, []byte("immutable segment"), 11); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("attempts=%d", calls.Load())
	}
	first, second := <-bodies, <-bodies
	if first != "immutable segment" || first != second {
		t.Fatalf("attempts=%q / %q", first, second)
	}
}
