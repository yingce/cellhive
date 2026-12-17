package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"cellhive/internal/bearertoken"
	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/config"
	"cellhive/internal/control"
	"cellhive/internal/coordination"
	"cellhive/internal/lease"
	"cellhive/internal/nodelog"
	"cellhive/internal/owner"
)

// Run with scripts/e2e/session-recovery.sh. Real processes and HTTP; no workerd
// required. Fault injection affects only this test's isolated FS bucket.
func TestSessionRecoveryProcesses(t *testing.T) {
	binary := os.Getenv("CELLHIVE_SESSION_E2E_BIN")
	if binary == "" {
		t.Skip("run scripts/e2e/session-recovery.sh")
	}
	root := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])
	secret := hex.EncodeToString(key[:])
	creds := config.DeriveCredentials(secret)
	mint := func(encoded, kid, typ, name string) string {
		t.Helper()
		key, err := bearertoken.DecodeKey(encoded)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().Unix()
		claims := bearertoken.Claims{Ver: 1, Type: typ, Subject: "session-e2e", Audience: "cellhive", IssuedAt: now, ExpiresAt: now + 300}
		if typ == "binding" {
			claims.Namespace, claims.Kind, claims.Name = "sessiontest", "kv", name
		}
		token, err := bearertoken.Mint(key, kid, claims)
		if err != nil {
			t.Fatal(err)
		}
		return "Bearer " + token
	}
	adminToken := func() string { return mint(creds.Admin, "token/admin", "admin", "") }
	registeredKV := map[string]control.Resource{}
	bindingToken := func(name string) string { return mint(creds.Binding, "token/scope", "binding", registeredKV[name].ID) }
	fs, err := bucket.NewFSBucket(filepath.Join(root, "bucket"))
	if err != nil {
		t.Fatal(err)
	}
	var b bucket.Bucket = fs
	coordinationURL := os.Getenv("CELLHIVE_SESSION_E2E_REDIS_URL")
	coordinationRegion := config.CoordinationNamespace("", filepath.Join(root, "bucket"), "")
	if coordinationURL != "" {
		if err := coordination.Initialize(t.Context(), fs, coordinationURL, coordinationRegion); err != nil {
			t.Fatal(err)
		}
		cb, err := coordination.Open(t.Context(), fs, coordinationURL, coordinationRegion)
		if err != nil {
			t.Fatal(err)
		}
		defer cb.Close()
		b = cb
	}
	type agent struct {
		node, session, dir, rest, admin string
		cmd                             *exec.Cmd
		log                             string
	}
	port := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		a := l.Addr().String()
		l.Close()
		return a
	}
	call := func(addr, method, path, header, token string, body []byte) (int, []byte, error) {
		req, err := http.NewRequest(method, "http://"+addr+path, bytes.NewReader(body))
		if err != nil {
			return 0, nil, err
		}
		if header != "" {
			req.Header.Set(header, token)
		}
		req.Header.Set("content-type", "application/json")
		resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		return resp.StatusCode, data, err
	}
	stop := func(a *agent) {
		if a.cmd != nil {
			_ = a.cmd.Process.Kill()
			_ = a.cmd.Wait()
			a.cmd = nil
		}
	}
	start := func(a *agent, session string) {
		a.session = session
		a.rest = port()
		a.admin = port()
		a.log = filepath.Join(root, session+".log")
		f, err := os.Create(a.log)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(binary)
		cmd.Stdout = f
		cmd.Stderr = f
		for _, v := range os.Environ() {
			if !strings.HasPrefix(v, "CELLHIVE_") && !strings.HasPrefix(v, "AWS_") && !strings.HasPrefix(v, "COS_") && !strings.HasPrefix(v, "OSS_") {
				cmd.Env = append(cmd.Env, v)
			}
		}
		env := map[string]string{"CELLHIVE_ROOT_KEY": secret, "CELLHIVE_NODE_ID": a.node, "CELLHIVE_SESSION_ID": session, "CELLHIVE_DATA_DIR": a.dir, "CELLHIVE_BUCKET_DIR": filepath.Join(root, "bucket"), "CELLHIVE_REST_ADDR": a.rest, "CELLHIVE_ADMIN_ADDR": a.admin, "CELLHIVE_ADVERTISE": a.rest, "CELLHIVE_PEER_URL": "http://" + a.rest, "CELLHIVE_LEASE_TTL": "3s", "CELLHIVE_DURABILITY": "fleet", "CELLHIVE_UPLOAD_INTERVAL": "100ms", "CELLHIVE_EPOCH_GC_INTERVAL": "0s", "CELLHIVE_WAKE_REPAIR_INTERVAL": "0s", "CELLHIVE_WAKER_INTERVAL": "0s", "CELLHIVE_TIMER_INTERVAL": "0s", "CELLHIVE_CRON_INTERVAL": "0s", "CELLHIVE_REBALANCE_INTERVAL": "0s", "CELLHIVE_CELL_IDLE": "0s"}
		if coordinationURL != "" {
			env["CELLHIVE_COORDINATION_BACKEND"] = coordinationURL
		}
		for k, v := range env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		if err := cmd.Start(); err != nil {
			f.Close()
			t.Fatal(err)
		}
		f.Close()
		a.cmd = cmd
	}
	ready := func(a *agent) {
		deadline := time.Now().Add(40 * time.Second)
		for time.Now().Before(deadline) {
			code, _, err := call(a.rest, "GET", "/readyz", "", "", nil)
			if err == nil && code == 200 {
				// REST readiness can precede the separate admin listener.
				// Wait for TCP only. Never retry the control request itself.
				if conn, err := net.DialTimeout("tcp", a.admin, 200*time.Millisecond); err == nil {
					conn.Close()
					return
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		data, _ := os.ReadFile(a.log)
		t.Fatalf("%s not ready:\n%s", a.node, data)
	}
	a := &agent{node: "a", dir: filepath.Join(root, "a")}
	c := &agent{node: "b", dir: filepath.Join(root, "b")}
	t.Cleanup(func() {
		stop(a)
		stop(c)
		if t.Failed() {
			for _, v := range []*agent{a, c} {
				d, _ := os.ReadFile(v.log)
				t.Logf("%s: %s", v.node, d)
			}
		}
	})
	start(a, "a-old")
	ready(a)
	start(c, "b-old")
	ready(c)
	for _, name := range []string{"ka", "kb"} {
		code, data, err := call(a.admin, "POST", "/v1/control/resource", "Authorization", adminToken(), []byte(fmt.Sprintf(`{"namespace":"sessiontest","kind":"kv","name":%q,"scope":"sessiontest/__kv__/%s"}`, name, name)))
		if err != nil || code != 200 {
			t.Fatalf("register %s: %d %s %v", name, code, data, err)
		}
		var r control.Resource
		if err := json.Unmarshal(data, &r); err != nil || r.ID == "" || r.Scope == "" {
			t.Fatalf("registration: %s %v", data, err)
		}
		registeredKV[name] = r
	}
	put := func(a *agent, name, key, value string) {
		code, data, err := call(a.rest, "POST", "/v1/kv/put?ns=sessiontest&key="+key, "Authorization", bindingToken(name), []byte(value))
		if err != nil || code != 200 {
			t.Fatalf("put %s/%s: %d %s %v", name, key, code, data, err)
		}
	}
	put(a, "ka", "base", "baseline-a")
	put(c, "kb", "base", "baseline-b")
	// Startup writes can be spool-only before a follower is eligible. The
	// injected fault later discards local spools, so first persist the setup
	// (including control registrations) instead of deleting its only copy.
	setupDeadline := time.Now().Add(5 * time.Second)
	for {
		pending := 0
		for _, v := range []*agent{a, c} {
			entries, err := filepath.Glob(filepath.Join(v.dir, "upload-spool", "*.spool"))
			if err != nil {
				t.Fatal(err)
			}
			pending += len(entries)
		}
		if pending == 0 {
			break
		}
		if time.Now().After(setupDeadline) {
			t.Fatalf("setup uploads did not drain: %d pending", pending)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Preserve the baseline; subsequent business objects are removed below.
	snapshots := map[string]map[string][]byte{}
	for _, name := range []string{"ka", "kb"} {
		prefix := "cells/" + registeredKV[name].Scope + "/ltx/"
		snapshots[prefix] = map[string][]byte{}
		keys, err := b.List(context.Background(), prefix)
		if err != nil || len(keys) == 0 {
			t.Fatalf("missing baseline %s: %v", prefix, err)
		}
		for _, k := range keys {
			d, _, err := b.Get(context.Background(), k)
			if err != nil {
				t.Fatal(err)
			}
			snapshots[prefix][k] = d
		}
	}
	for i := 0; i < 40; i++ {
		put(a, "ka", fmt.Sprintf("key%d", i), fmt.Sprintf("a-value%d", i))
		put(c, "kb", fmt.Sprintf("key%d", i), fmt.Sprintf("b-value%d", i))
	}
	for _, v := range []*agent{a, c} {
		rec, _, err := nodelog.New(b, v.node).Get(context.Background(), v.node, v.session)
		if err != nil || rec.ProtoVersion != nodelog.ProtoVersionIdentity {
			t.Fatalf("v3 fleet session missing: %+v %v", rec, err)
		}
	}
	oldA, oldB := a.rest, c.rest
	stop(a)
	stop(c)
	// Simulate the ACK-before-upload window after the writers have stopped:
	// preserve follower logs and restore only the test cells' bucket baseline.
	for prefix, snapshot := range snapshots {
		if err := os.RemoveAll(filepath.Join(root, "bucket", prefix)); err != nil {
			t.Fatal(err)
		}
		for k, d := range snapshot {
			if _, err := b.Put(context.Background(), k, d); err != nil {
				t.Fatal(err)
			}
		}
	}
	staleControlPath := filepath.Join(c.dir, "cells", "__platform__", "__control__", "main.db")
	// Non-owner control reads no longer create a local SQLite replica. Build
	// the obsolete schema-only replica explicitly instead of depending on a
	// startup side effect. It must lack the registrations recovered below.
	staleDir := t.TempDir()
	staleStore, err := cellstore.New(staleDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = staleStore.Close() })
	staleMetadata := control.New(staleStore, nil)
	if err := staleMetadata.EnsureSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	resources, err := staleMetadata.Resources(context.Background(), "sessiontest", "kv")
	if err != nil || len(resources) != 0 {
		t.Fatalf("stale fixture must lack registrations: %+v %v", resources, err)
	}
	// Close checkpoints the fixture, so copying main.db alone is sufficient.
	if err := staleStore.Close(); err != nil {
		t.Fatal(err)
	}
	staleControl, err := os.ReadFile(filepath.Join(staleDir, "cells", "__platform__", "__control__", "main.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []*agent{a, c} {
		for _, name := range []string{"cells", "upload-spool"} {
			if err := os.RemoveAll(filepath.Join(v.dir, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Retain B's obsolete pinned control replica, as a real PVC restart does.
	if err := os.MkdirAll(filepath.Dir(staleControlPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staleControlPath, staleControl, 0600); err != nil {
		t.Fatal(err)
	}
	start(a, "a-new")
	// The missing follower must block the affected key even though A is ready.
	assertUnavailable := func() {
		t.Helper()
		ready(a)
		code, body, err := call(a.rest, "GET", "/v1/kv/get?ns=sessiontest&key=key0", "Authorization", bindingToken("ka"), nil)
		if err != nil || code < 500 {
			t.Fatalf("missing follower should block ka: %d %q %v", code, body, err)
		}
	}
	assertUnavailable()
	// Interrupt recovery and verify that no partial read was published.
	stop(a)
	rec, _, err := nodelog.New(b, "a").Get(context.Background(), "a", "a-old")
	if err != nil || rec.Status == nodelog.StatusSealed {
		t.Fatalf("interrupted recovery incorrectly sealed: %+v %v", rec, err)
	}
	start(a, "a-after-interruption")
	// Reuse B's node name with an EMPTY data directory after its old lease
	// expires. It can recover its own owner log from A, but must not satisfy
	// A's requirement for the old B follower disk.
	time.Sleep(3300 * time.Millisecond)
	empty := &agent{node: "b", dir: filepath.Join(root, "b-empty")}
	t.Cleanup(func() { stop(empty) })
	start(empty, "b-empty")
	deadline := time.Now().Add(10 * time.Second)
	published := false
	for time.Now().Before(deadline) {
		l, lerr := lease.NewManager(b, "observer", "observer", "", "", time.Second).Get(context.Background(), "b")
		if lerr == nil && l.Session == "b-empty" {
			published = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !published {
		d, _ := os.ReadFile(empty.log)
		t.Fatalf("empty B failed to publish replacement identity: %s", d)
	}
	assertUnavailable()
	rec, _, err = nodelog.New(b, "a").Get(context.Background(), "a", "a-old")
	if err != nil || rec.Status == nodelog.StatusSealed {
		t.Fatalf("empty replacement sealed missing data: %+v %v", rec, err)
	}
	stop(empty)
	time.Sleep(3300 * time.Millisecond)
	start(c, "b-new")
	ready(a)
	ready(c)
	// B must take over control and hydrate the acknowledged registrations,
	// even though the test left an obsolete schema-only local DB.
	code, body, err := call(c.admin, "GET", "/v1/control/resources?namespace=sessiontest", "Authorization", adminToken(), nil)
	if err != nil || code != 200 || !bytes.Contains(body, []byte(`"name":"ka"`)) || !bytes.Contains(body, []byte(`"name":"kb"`)) {
		t.Fatalf("pinned control takeover lost registrations: %d %s %v", code, body, err)
	}
	if a.rest == oldA || c.rest == oldB {
		t.Fatal("test must change both peer addresses")
	}
	for _, pair := range []struct {
		a            *agent
		name, prefix string
	}{{a, "ka", "a"}, {c, "kb", "b"}} {
		for i := 0; i < 40; i++ {
			code, data, err := call(pair.a.rest, "GET", fmt.Sprintf("/v1/kv/get?ns=sessiontest&key=key%d", i), "Authorization", bindingToken(pair.name), nil)
			want := fmt.Sprintf("%s-value%d", pair.prefix, i)
			if err != nil || code != 200 || string(data) != want {
				t.Fatalf("lost acknowledged %s key%d: %d %q want %q err=%v", pair.name, i, code, data, want, err)
			}
		}
	}
	for _, v := range []*agent{a, c} {
		// Background discovery runs independently every 30 seconds.
		deadline := time.Now().Add(70 * time.Second)
		for {
			rec, _, err := nodelog.New(b, v.node).Get(context.Background(), v.node, v.node+"-old")
			if err == nil && rec.Status == nodelog.StatusSealed && len(rec.CoveredSeq) > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("old session not durably covered: %+v %v", rec, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	t.Log("PASS: both addresses changed; interrupted recovery restarted; empty replacement disk refused; original follower disk restored; 80 acknowledged values restored; stale pinned control registrations restored; both old sessions sealed")
	// Pause the actual owner beyond its published lease, let its peer recover
	// and take over, then resume it. Its late renewal must not resurrect it.
	scope, err := cell.ParseScope(registeredKV["ka"].Scope)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := b.Get(context.Background(), owner.Key(scope))
	if err != nil {
		t.Fatal(err)
	}
	prior, err := cell.UnmarshalOwner(raw)
	if err != nil {
		t.Fatal(err)
	}
	paused, peerAgent := a, c
	if prior.Node == c.node {
		paused, peerAgent = c, a
	} else if prior.Node != a.node {
		t.Fatalf("unknown owner %+v", prior)
	}
	if err := paused.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3300 * time.Millisecond)
	code, data, err := call(peerAgent.rest, "GET", "/v1/kv/get?ns=sessiontest&key=key0", "Authorization", bindingToken("ka"), nil)
	if err != nil || code != 200 || string(data) != "a-value0" {
		t.Fatalf("paused-owner takeover: %d %q %v", code, data, err)
	}
	raw, _, err = b.Get(context.Background(), owner.Key(scope))
	if err != nil {
		t.Fatal(err)
	}
	current, err := cell.UnmarshalOwner(raw)
	if err != nil || current.Node != peerAgent.node || current.Epoch <= prior.Epoch {
		t.Fatalf("peer did not take over: %+v %v", current, err)
	}
	resumed := paused.cmd
	if err := resumed.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- resumed.Wait() }()
	select {
	case err := <-exited:
		paused.cmd = nil
		if err == nil || resumed.ProcessState.ExitCode() != 1 {
			t.Fatalf("expired process exit=%v state=%v", err, resumed.ProcessState)
		}
	case <-time.After(5 * time.Second):
		_ = resumed.Process.Kill()
		<-exited
		paused.cmd = nil
		t.Fatal("resumed expired session did not exit")
	}
	oldLog, _ := os.ReadFile(paused.log)
	if !bytes.Contains(oldLog, []byte("permanently fenced")) {
		t.Fatalf("missing fence exit: %s", oldLog)
	}
	start(paused, paused.node+"-after-fence")
	ready(paused)
	code, data, err = call(paused.rest, "GET", "/v1/kv/get?ns=sessiontest&key=key0", "Authorization", bindingToken("ka"), nil)
	if err != nil || code != 200 || string(data) != "a-value0" {
		t.Fatalf("fresh-session read after fence: %d %q %v", code, data, err)
	}
	// Default replication GC is DEFERRED (ADR-307/ADR-308): the predecessor
	// epoch's payload must still exist after the takeover and restart.
	keptEpochs := 0
	for epoch := uint64(1); epoch < current.Epoch; epoch++ {
		prefix := fmt.Sprintf("cells/%s/ltx/e%d/", scope.String(), epoch)
		keys, lerr := b.List(context.Background(), prefix)
		if lerr != nil {
			t.Fatal(lerr)
		}
		if len(keys) > 0 {
			keptEpochs++
		}
	}
	if keptEpochs == 0 {
		t.Fatal("default GC removed every predecessor epoch payload")
	}
	t.Log("PASS: SIGSTOP owner past TTL; peer recovered and advanced epoch; SIGCONT old owner exited 1; new session recovered and read acknowledged value; at least one predecessor epoch payload retained by default DEFERRED GC")

}
