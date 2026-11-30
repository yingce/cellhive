package server

import (
	"cellhive/internal/bucket"
	"cellhive/internal/coordination"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/config"
	"cellhive/internal/lease"
	"cellhive/internal/owner"
	"cellhive/internal/peer"
	"cellhive/internal/recovery"
	"cellhive/internal/upload"
)

func TestDORecoverScopeWhileCellAgentSessionStaysLive(t *testing.T) {
	for _, backend := range []string{"object", "redis"} {
		t.Run(backend, func(t *testing.T) { runTestDORecoverScopeWhileCellAgentSessionStaysLive(t, backend) })
	}
}

func runTestDORecoverScopeWhileCellAgentSessionStaysLive(t *testing.T, backend string) {
	ctx := context.Background()
	s := newDORecoveryServer(t, backend)
	s.Recovery = recovery.New(s.Replica, peer.NewHTTPTransport(testAuthConfig(config.Config{}).TokenPeer, nil))
	if err := s.Lease.Publish(ctx, lease.Load{}); err != nil {
		t.Fatal(err)
	}
	spool, err := peer.NewSpool(filepath.Join(t.TempDir(), "spool"))
	if err != nil {
		t.Fatal(err)
	}
	follower := New(Deps{Cfg: testAuthConfig(config.Config{TokenPeer: "tok", TokenInternal: "tok", TokenDispatch: "tok", ScopeSecret: "tok"}), Spool: spool})
	fh := httptest.NewServer(follower.Handler())
	defer fh.Close()
	capture := cell.Scope{Namespace: "workerd", Class: "__do__", ID: "facet"}
	if _, err := s.Owner.Claim(ctx, capture, time.Now()); err != nil {
		t.Fatal(err)
	}
	doScope := owner.DOScope("demo", "w", "C", 0)
	doOwner, err := s.Owner.ClaimAs(ctx, doScope, "do-b", "http://do-b", cell.RoleCellAgent, time.Minute, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.NodeLog.Open(ctx, "s1", 1, []string{fh.URL}); err != nil {
		t.Fatal(err)
	}
	if err := s.ensureDORecoveryPointer(ctx, capture, doRecoveryPointer{
		DOOwnerScope: doScope.String(), DOOwnerEpoch: doOwner.Epoch, DOOwnerNode: "do-b",
		CaptureNode: "node-1", CaptureSession: "s1",
	}); err != nil {
		t.Fatal(err)
	}
	seg := nativeTestFile(t, 1, 1, []byte("do-write"))
	transport := peer.NewHTTPTransport(testAuthConfig(config.Config{}).TokenPeer, nil).WithSession("s1")
	if err := transport.Append(ctx, fh.URL, capture, 1, seg); err != nil {
		t.Fatal(err)
	}
	// Graceful cell-agent handoff can delete the capture owner record while its
	// process session and unrelated cells stay live. The durable pointer must
	// still locate the follower-confirmed DO write.
	if err := s.Owner.Release(ctx, capture, 1); err != nil {
		t.Fatal(err)
	}
	url := "/v1/internal/do/recover-scope"
	body := fmt.Sprintf(`{"scope":%q,"owner_scope":%q,"owner_node":"do-b","owner_epoch":%d}`, capture.String(), doScope.String(), doOwner.Epoch)
	if rr := do(t, s.Handler(), http.MethodPost, url, "tok", []byte(body)); rr.Code != http.StatusOK {
		t.Fatalf("recover = %d %s", rr.Code, rr.Body.String())
	}
	if keys, err := s.Replica.ListSegments(ctx, capture, 1); err != nil || len(keys) != 1 {
		t.Fatalf("recovered segments = %v, %v", keys, err)
	}
	other := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "other"}
	if err := transport.Append(ctx, fh.URL, other, 1, seg); err != nil {
		t.Fatalf("live session sealed: %v", err)
	}
	bad := fmt.Sprintf(`{"scope":%q,"owner_scope":%q,"owner_node":"old-do","owner_epoch":%d}`, capture.String(), doScope.String(), doOwner.Epoch)
	if rr := do(t, s.Handler(), http.MethodPost, url, "tok", []byte(bad)); rr.Code != http.StatusConflict {
		t.Fatalf("stale owner = %d, want 409", rr.Code)
	}
}

func TestDORecoverPublishesLocallyAcknowledgedCapture(t *testing.T) {
	s := newDORecoveryServer(t, "object")
	s.Recovery = recovery.New(s.Replica, nil)
	sc := cell.Scope{Namespace: "demo", Class: "Counter", ID: "facet"}
	shard := owner.DOScope("demo", "worker", "Counter", 0)
	ctx := t.Context()
	o, err := s.Owner.ClaimAs(ctx, shard, "do-a", "http://do-a", cell.RoleCellAgent, time.Minute, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	sp, err := upload.OpenSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	s.Uploader = upload.New(s.Replica, nil, 100, 1<<20, time.Hour)
	s.Uploader.SetSpool(sp)
	if err := s.Uploader.EnqueueSpool(ctx, sc, 1, nativeTestFile(t, 1, 1, []byte("count=12"))); err != nil {
		t.Fatal(err)
	}
	// The runtime can reach a different agent from the one holding the spool.
	// Both agents share the authoritative bucket and owner records.
	ingress, _ := newTestServer(t)
	ingress.Owner = s.Owner
	ingress.Cfg.NodeID = "ingress"
	ingress.Bucket = s.Bucket
	ingress.Recovery = s.Recovery
	captureServer := httptest.NewServer(s.Handler())
	defer captureServer.Close()
	if _, err := s.Owner.ClaimAs(ctx, sc, s.Cfg.NodeID, captureServer.URL, cell.RoleCellAgent, time.Minute, time.Now()); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"scope":%q,"owner_scope":%q,"owner_node":"do-a","owner_epoch":%d}`, sc.String(), shard.String(), o.Epoch)
	if rr := do(t, ingress.Handler(), http.MethodPost, "/v1/internal/do/recover-scope", "tok", []byte(body)); rr.Code != http.StatusOK {
		t.Fatalf("recover = %d %s", rr.Code, rr.Body.String())
	}
	if keys, err := s.Replica.ListSegments(ctx, sc, 1); err != nil || len(keys) != 1 {
		t.Fatalf("published capture = %v, %v", keys, err)
	}
}

func TestDORecoveryPointerABARoundTrip(t *testing.T) {
	for _, backend := range []string{"object", "redis"} {
		t.Run(backend, func(t *testing.T) { runTestDORecoveryPointerABARoundTrip(t, backend) })
	}
}

func runTestDORecoveryPointerABARoundTrip(t *testing.T, backend string) {
	ctx := context.Background()
	s := newDORecoveryServer(t, backend)
	s.Recovery = recovery.New(s.Replica, peer.NewHTTPTransport(testAuthConfig(config.Config{}).TokenPeer, nil))
	if err := s.Lease.Publish(ctx, lease.Load{}); err != nil {
		t.Fatal(err)
	}
	spool, err := peer.NewSpool(filepath.Join(t.TempDir(), "spool"))
	if err != nil {
		t.Fatal(err)
	}
	fh := httptest.NewServer(New(Deps{Cfg: testAuthConfig(config.Config{TokenPeer: "tok", TokenInternal: "tok", TokenDispatch: "tok", ScopeSecret: "tok"}), Spool: spool}).Handler())
	defer fh.Close()
	if _, err := s.NodeLog.Open(ctx, "s1", 1, []string{fh.URL}); err != nil {
		t.Fatal(err)
	}
	transport := peer.NewHTTPTransport(testAuthConfig(config.Config{}).TokenPeer, nil).WithSession("s1")
	sc := cell.Scope{Namespace: "workerd", Class: "__do__", ID: "same-facet"}
	for i, node := range []string{"do-a", "do-b", "do-a"} {
		epoch := uint64(i + 1)
		p := doRecoveryPointer{DOOwnerScope: owner.DOScope("demo", "w", "C", 0).String(), DOOwnerEpoch: epoch, DOOwnerNode: node, CaptureNode: "node-1", CaptureSession: "s1"}
		if err := s.ensureDORecoveryPointer(ctx, sc, p); err != nil {
			t.Fatalf("pointer epoch %d: %v", epoch, err)
		}
		seg := nativeTestFile(t, epoch, epoch, []byte(fmt.Sprintf("value-%d", epoch)))
		if err := transport.Append(ctx, fh.URL, sc, 1, seg); err != nil {
			t.Fatal(err)
		}
		if _, err := s.recoverDOPointer(ctx, sc, p); err != nil {
			t.Fatalf("recover epoch %d: %v", epoch, err)
		}
	}
	if keys, err := s.Replica.ListSegments(ctx, sc, 1); err != nil || len(keys) != 3 {
		t.Fatalf("A-B-A segments = %v, %v", keys, err)
	}
	stale := doRecoveryPointer{DOOwnerScope: owner.DOScope("demo", "w", "C", 0).String(), DOOwnerEpoch: 1, DOOwnerNode: "do-a", CaptureNode: "other-agent", CaptureSession: "other-session"}
	if err := s.ensureDORecoveryPointer(ctx, sc, stale); err == nil {
		t.Fatal("old owner replaced newer recovery pointer")
	}
}

// Metadata must never touch the object backend after the offline import.
type rejectRecoveryMetadata struct{ bucket.Bucket }

func recoveryMetadataKey(k string) bool {
	return strings.HasPrefix(k, "node-logs/") || strings.HasSuffix(k, "/do-recovery.json")
}
func (b *rejectRecoveryMetadata) Get(c context.Context, k string) ([]byte, string, error) {
	if recoveryMetadataKey(k) {
		return nil, "", fmt.Errorf("unexpected COS recovery GET: %s", k)
	}
	return b.Bucket.Get(c, k)
}
func (b *rejectRecoveryMetadata) ConditionalCreate(c context.Context, k string, v []byte) (string, error) {
	if recoveryMetadataKey(k) {
		return "", fmt.Errorf("unexpected COS recovery create: %s", k)
	}
	return b.Bucket.ConditionalCreate(c, k, v)
}
func (b *rejectRecoveryMetadata) CAS(c context.Context, k string, v []byte, e string) (string, error) {
	if recoveryMetadataKey(k) {
		return "", fmt.Errorf("unexpected COS recovery CAS: %s", k)
	}
	return b.Bucket.CAS(c, k, v, e)
}
func newDORecoveryServer(t *testing.T, backend string) *Server {
	t.Helper()
	if backend == "object" {
		s, _ := newTestServer(t)
		return s
	}
	endpoint := os.Getenv("CELLHIVE_TEST_COORDINATION_URL")
	if endpoint == "" {
		t.Skip("requires isolated Redis")
	}
	s, _ := newTestServerWithBucket(t, func(base bucket.Bucket) bucket.Bucket {
		region := fmt.Sprintf("do-recovery-test-%d", time.Now().UnixNano())
		if err := coordination.Initialize(t.Context(), base, endpoint, region); err != nil {
			t.Fatal(err)
		}
		b, err := coordination.Open(t.Context(), base, endpoint, region)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.Close() })
		b.Base = &rejectRecoveryMetadata{Bucket: base}
		return b
	})
	return s
}
