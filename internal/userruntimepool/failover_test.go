package userruntimepool

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"cellhive/internal/control"
	"cellhive/internal/userruntime"
	"cellhive/internal/workerdpool"
)

func runtimeFixture(t *testing.T, cpu int, slots int) (*Manager, func(string, string) (int, string)) {
	t.Helper()
	bin, err := userruntime.FindWorkerd()
	if err != nil {
		t.Skip(err)
	}
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/host":
			k := r.URL.Query().Get("host")
			json.NewEncoder(w).Encode(control.HostView{Routes: []control.HostRoute{{Namespace: "n", Worker: k, Path: "/"}}, Workers: map[string]control.HostWorkerPtr{"n/" + k: {Version: 1, BundleSHA: k}}})
		case "/v1/control/worker":
			json.NewEncoder(w).Encode(map[string]any{"version": 1, "bundle_sha": r.URL.Query().Get("worker"), "limits": map[string]int{"cpuMs": cpu}})
		case "/v1/internal/bundle-url":
			w.WriteHeader(501)
		case "/v1/internal/bundle":
			io.WriteString(w, `export default {async fetch(r){
     const path=new URL(r.url).pathname;
     if(path==='/wait')await new Promise(resolve=>setTimeout(resolve,500));
     let n=0;
     const loops=path==='/stall'?2100:path==='/compute'?300:0;
     for(let j=0;j<loops;j++)for(let i=0;i<1000000;i++)n+=Math.sqrt(i+j);
     return new Response(n?'computed':'ok');
   }}`)
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(agent.Close)
	m, err := NewManager(context.Background(), bin, t.TempDir(), userruntime.Config{CellURL: agent.URL, CellToken: testJWTKey, DispatchToken: testJWTKey, PlatformJS: "../../workerd/user-runtime", FacadesJS: "../../workerd/platform/facades.js", DisableTenantLogs: true}, workerdpool.Config{MaxSlots: slots, MemoryUtilization: 0.60})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := m.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	router := NewRouter(agent.URL, testJWTKey, testJWTKey)
	t.Cleanup(router.Close)
	proxy := workerdpool.NewProxy(m.Supervisor, router.Public, m.Acquire)
	t.Cleanup(proxy.Close)
	return m, func(host, path string) (int, string) {
		req := httptest.NewRequest("GET", "http://"+host+path, nil)
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, req)
		return w.Code, w.Body.String()
	}
}

func TestSharedFailoverWithLargeBusyChild(t *testing.T) {
	m, get := runtimeFixture(t, 0, 3)
	p := m.Supervisor.Pool
	s, err := m.Acquire(context.Background(), workerdpool.FunctionKey{Namespace: "n", Worker: "heavy.test", Version: 1, BundleSHA: "heavy.test"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Release(s.ID, s.Generation, time.Now())
	p.UpdateResources(workerdpool.Resources{MemoryLimit: 4 << 30, MemoryCurrent: 1220 << 20})
	p.ObserveSlot(s.ID, s.Generation, 1400<<20)
	if !p.Drain(s.ID, s.Generation) {
		t.Fatal("missing child")
	}
	status, body := get("other.test", "/")
	if status != 200 || body != "ok" || !m.Ready() {
		t.Fatalf("peer during drain: %d %q ready=%v", status, body, m.Ready())
	}
	if p.CanStop(s.ID, s.Generation) {
		t.Fatal("lost original lease")
	}
}

func TestExplicitAdaptiveCPU(t *testing.T) {
	requireFork(t)
	m, get := runtimeFixture(t, 100, 1)
	before := m.Supervisor.Pool.Slots()[0]
	if status, body := get("slow.test", "/wait"); status != 200 || body != "ok" {
		t.Fatalf("async: %d %q", status, body)
	}
	status, body := get("slow.test", "/compute")
	t.Logf("synchronous CPU result %d %.160s", status, body)
	if status != 500 || !strings.Contains(body, "CPU time limit exceeded") {
		t.Fatalf("CPU limit ignored: %d", status)
	}
	for _, host := range []string{"peer.test", "slow.test"} {
		if status, body = get(host, "/"); status != 200 || body != "ok" {
			t.Fatalf("after CPU: %d %q", status, body)
		}
	}
	if after := m.Supervisor.Pool.Slots(); len(after) != 1 || after[0].Generation != before.Generation || after[0].Draining {
		t.Fatal("CPU overflow affected the shared child")
	}
}

func requireFork(t *testing.T) {
	t.Helper()
	if os.Getenv("CELLHIVE_TEST_FORK") != "1" {
		t.Skip("set CELLHIVE_TEST_FORK=1 and CELLHIVE_WORKERD to test the CellHive fork")
	}
}

// Exercise the real watchdog without relying on JS wall time (the isolate
// clock can be frozen during synchronous work). Bound the workload even if
// the watchdog fails.
func TestBlockedChildKeepsPeerAvailable(t *testing.T) {
	requireFork(t)
	m, get := runtimeFixture(t, 0, 3)
	p := m.Supervisor.Pool
	start := time.Now()
	done := make(chan bool, 1)
	go func() {
		status, body := get("stall.test", "/stall")
		done <- status == 200 && body == "computed"
	}()
	var blocked workerdpool.Slot
	for blocked.ID == "" {
		for _, s := range p.Slots() {
			if s.Draining && s.Inflight == 1 {
				blocked = s
			}
		}
		if time.Since(start) > 10*time.Second {
			t.Fatalf("watchdog did not drain: %+v", p.Slots())
		}
		time.Sleep(10 * time.Millisecond)
	}
	peerStart := time.Now()
	for i := 0; i < 12; i++ {
		if status, body := get("peer.test", "/"); status != 200 || body != "ok" || !m.Ready() {
			t.Fatalf("peer request %d during drain: %d %q ready=%v", i, status, body, m.Ready())
		}
	}
	t.Logf("draining at %v, 12 peer responses in %v", peerStart.Sub(start), time.Since(peerStart))
	select {
	case <-done:
		t.Fatal("peer traffic did not complete before original invocation")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("original invocation interrupted")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("original invocation stuck")
	}
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		var shared int
		var pinned bool
		for _, s := range p.Slots() {
			if s.Draining || !s.Ready || s.Generation == blocked.Generation {
				continue
			}
			if s.Mode == workerdpool.Shared {
				shared++
			} else if s.Key.Worker == "stall.test" && s.Key.Version == 1 {
				pinned = true
			}
		}
		if shared == 2 && pinned {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("failed to recover shared pair and isolate version: %+v", p.Slots())
}

func TestLostGenerationDoesNotReplayOnSpare(t *testing.T) {
	m, get := runtimeFixture(t, 0, 3)
	status := make(chan int, 1)
	go func() {
		code, _ := get("lost.test", "/wait")
		status <- code
	}()
	deadline := time.Now().Add(3 * time.Second)
	var active workerdpool.Slot
	for active.ID == "" && time.Now().Before(deadline) {
		for _, s := range m.Supervisor.Pool.Slots() {
			if s.Inflight == 1 {
				active = s
			}
		}
		time.Sleep(time.Millisecond)
	}
	if active.ID == "" {
		t.Fatal("missing active generation")
	}
	if err := m.Supervisor.KillGeneration(active.ID, active.Generation); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-status:
		if code != http.StatusBadGateway {
			t.Fatalf("interrupted invocation returned %d, want unknown result", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("interrupted request stuck")
	}
	if code, body := get("peer.test", "/"); code != 200 || body != "ok" {
		t.Fatalf("peer: %d %q", code, body)
	}
}

func TestReadyRecoversWithoutIncomingTraffic(t *testing.T) {
	m, _ := runtimeFixture(t, 0, 1)
	s := m.Supervisor.Pool.Slots()[0]
	if err := m.Supervisor.KillGeneration(s.ID, s.Generation); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if m.Ready() {
			for _, slot := range m.Supervisor.Pool.Slots() {
				if slot.Mode == workerdpool.Shared && slot.Generation > s.Generation && slot.Ready {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("controller did not replace lost shared process")
}
