package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/peer"
	"cellhive/internal/restore"
	"cellhive/internal/upload"
)

type delayedObservationSink struct{ upload.Sink }

func (s delayedObservationSink) AppendBatch(ctx context.Context, sc cell.Scope, epoch uint64, segs [][]byte) (string, string, error) {
	time.Sleep(60 * time.Millisecond)
	return s.Sink.AppendBatch(ctx, sc, epoch, segs)
}

func TestSlowCommitObservationIdentifiesBucketWait(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "observed"}
	rr := do(t, s.Handler(), http.MethodPost, "/v1/internal/claim", "tok", []byte(`{"scope":"`+sc.String()+`"}`))
	if rr.Code != http.StatusOK {
		t.Fatalf("claim: %d %s", rr.Code, rr.Body.String())
	}
	ctx, cancel := context.WithCancel(t.Context())
	up := upload.New(delayedObservationSink{s.Replica}, s.Log, 64, 1<<20, time.Millisecond)
	up.Start(ctx)
	defer func() { cancel(); up.Stop() }()
	s.Uploader = up
	// Remove discovery to exercise the deterministic no-peer fallback.
	s.Lease = nil
	var buf bytes.Buffer
	s.Log = slog.New(slog.NewJSONHandler(&buf, nil))
	seg := nativeTestFile(t, 1, 1, []byte("observed"))
	result, err := s.commitSegmentCore(ctx, sc, 1, seg, nil, false, false)
	if err != nil || result.Mode != "bucket-batch" {
		t.Fatalf("result: %+v %v", result, err)
	}
	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("log %s: %v", buf.String(), err)
	}
	if record["mode"] != "bucket-batch" || record["reason"] != "no_eligible_follower" || record["start_txid"] != float64(1) || record["end_txid"] != float64(1) {
		t.Fatalf("wrong correlation: %v", record)
	}
	if record["bucket_ms"].(float64) < 60 || record["replicate_ms"].(float64) != 0 {
		t.Fatalf("wrong attribution: %v", record)
	}
}

type countingBatchSink struct {
	mu    sync.Mutex
	calls int
	segs  int
}

func (s *countingBatchSink) AppendBatch(_ context.Context, _ cell.Scope, _ uint64, segs [][]byte) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.segs += len(segs)
	return "", "", nil
}

func TestSerialBucketCommitsShareOneUpload(t *testing.T) {
	s, _ := newTestServer(t)
	s.Cfg.Durability = "bucket"
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "batched"}
	rr := do(t, s.Handler(), http.MethodPost, "/v1/internal/claim", "tok", []byte(`{"scope":"`+sc.String()+`"}`))
	if rr.Code != http.StatusOK {
		t.Fatalf("claim: %d %s", rr.Code, rr.Body.String())
	}
	sink := &countingBatchSink{}
	ctx, cancel := context.WithCancel(t.Context())
	up := upload.New(sink, s.Log, 256, 1<<20, time.Hour)
	spool, err := upload.OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	up.SetSpool(spool)
	up.Start(ctx)
	defer func() {
		cancel()
		up.Stop()
	}()
	s.Uploader = up
	s.Lease = nil
	res, err := s.commitSegmentCore(ctx, sc, 1, nativeTestFile(t, 1, 1, []byte("a")), nil, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if res.Mode != "bucket-spool" {
		t.Fatalf("mode = %q, want bucket-spool", res.Mode)
	}
	if _, err := s.commitSegmentCore(ctx, sc, 1, nativeTestFile(t, 2, 2, []byte("b")), nil, false, false); err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	earlyCalls := sink.calls
	sink.mu.Unlock()
	if earlyCalls != 0 {
		t.Fatalf("serial commits uploaded %d times before the flush", earlyCalls)
	}
	if err := up.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.calls != 1 || sink.segs != 2 {
		t.Fatalf("flush calls=%d segs=%d, want 1 call of 2 segments", sink.calls, sink.segs)
	}
}

// blockedUploadSink holds AppendBatch until release is closed. It models a
// stalled object PUT so callers can tell spool acknowledgement from bucket proof.
type blockedUploadSink struct {
	release <-chan struct{}
	calls   atomic.Uint64
}

func (s *blockedUploadSink) AppendBatch(ctx context.Context, _ cell.Scope, _ uint64, _ [][]byte) (string, string, error) {
	s.calls.Add(1)
	select {
	case <-s.release:
		return "blocked-key", "etag", nil
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

func TestRequireBucketWaitsForObjectPutWhileSpoolReturns(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "bucket-proof-wait"}
	rr := do(t, s.Handler(), http.MethodPost, "/v1/internal/claim", "tok", []byte(`{"scope":"`+sc.String()+`"}`))
	if rr.Code != http.StatusOK {
		t.Fatalf("claim: %d %s", rr.Code, rr.Body.String())
	}
	release := make(chan struct{})
	sink := &blockedUploadSink{release: release}
	ctx, cancel := context.WithCancel(t.Context())
	up := upload.New(sink, s.Log, 256, 1<<20, time.Hour)
	spool, err := upload.OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	up.SetSpool(spool)
	up.Start(ctx)
	defer func() {
		close(release)
		cancel()
		up.Stop()
	}()
	s.Uploader = up
	s.Lease = nil

	spoolRes, err := s.commitSegmentCore(ctx, sc, 1, nativeTestFile(t, 1, 1, []byte("spool")), nil, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if spoolRes.Mode != "bucket-spool" {
		t.Fatalf("ordinary write mode = %q, want bucket-spool", spoolRes.Mode)
	}
	if sink.calls.Load() != 0 {
		t.Fatalf("ordinary write uploaded before ack: calls=%d", sink.calls.Load())
	}

	proofCtx, proofCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer proofCancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.commitSegmentCore(proofCtx, sc, 1, nativeTestFile(t, 2, 2, []byte("proof")), nil, false, true)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("requireBucket returned while the object PUT was still blocked")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("requireBucket err = %v, want context deadline while PUT blocked", err)
		}
	case <-time.After(time.Second):
		t.Fatal("requireBucket neither returned nor cancelled while PUT blocked")
	}
}

// A fsynced owner spool is not a proof available after losing the owner disk.
// Use the real capture and replica chain, then restore the acknowledged row.
type gatedReplicaSink struct {
	upload.Sink
	release <-chan struct{}
}

func (s gatedReplicaSink) AppendBatch(ctx context.Context, sc cell.Scope, epoch uint64, segments [][]byte) (string, string, error) {
	select {
	case <-s.release:
		return s.Sink.AppendBatch(ctx, sc, epoch, segments)
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

func TestCellCaptureSpoolProofIsNotRemoteProof(t *testing.T) {
	s, _ := newTestServer(t)
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "capture-remote-proof"}
	rr := do(t, s.Handler(), http.MethodPost, "/v1/internal/claim", "tok", []byte(`{"scope":"`+sc.String()+`"}`))
	if rr.Code != http.StatusOK {
		t.Fatalf("claim: %d %s", rr.Code, rr.Body.String())
	}
	s.Lease = nil
	s.Capture = &cellcapture.Manager{
		Store: s.Store, Committer: s.CaptureCommitter(), AutoSnapshot: true,
		Owner: func(context.Context, cell.Scope) (bool, uint64, error) { return true, 1, nil },
	}
	defer s.Capture.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	release := make(chan struct{})
	var released sync.Once
	unblock := func() { released.Do(func() { close(release) }) }
	defer unblock()
	up := upload.New(gatedReplicaSink{Sink: s.Replica, release: release}, s.Log, 256, 1<<20, time.Hour)
	spool, err := upload.OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	up.SetSpool(spool)
	up.Start(ctx)
	defer func() { cancel(); up.Stop() }()
	s.Uploader = up
	if _, err := s.Capture.Ensure(ctx, sc); err != nil {
		t.Fatal(err)
	}
	c, err := s.Store.Cell(ctx, sc)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := c.PutTx(ctx, "must-survive-owner-loss", []byte("remote-value"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Capture.Wait(ctx, sc, ticket); err != nil {
		t.Fatal(err)
	}
	assertRestored := func(wantRows int) {
		t.Helper()
		segments, err := s.Replica.Restore(ctx, sc, 1)
		if err != nil {
			t.Fatal(err)
		}
		raw := make([][]byte, 0, len(segments))
		for _, segment := range segments {
			raw = append(raw, segment.Raw)
		}
		dst := filepath.Join(t.TempDir(), "restored.db")
		if _, err := restore.ApplyFile(dst, raw); err != nil {
			t.Fatal(err)
		}
		db, err := cellstore.Open(dst)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var rows int
		if err := db.QueryRow(`SELECT count(*) FROM _cf_kv WHERE key='must-survive-owner-loss' AND value=?`, []byte("remote-value")).Scan(&rows); err != nil || rows != wantRows {
			t.Fatalf("restored matching rows=%d want=%d err=%v", rows, wantRows, err)
		}
	}
	// The existing configured proof accepts spool fsync. It must never be used
	// to justify discarding local state and restoring the bucket-only prefix.
	assertRestored(0)
	unblock()
	if err := up.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Capture.Wait(ctx, sc, ticket); err != nil {
		t.Fatal(err)
	}
	assertRestored(1)
}

func TestPipelinedFleetProvesEarlierSpoolAndPlatformControl(t *testing.T) {
	owner, _ := newTestServer(t)
	follower, _ := newTestServer(t)
	peerHTTP := httptest.NewServer(follower.Handler())
	defer peerHTTP.Close()
	owner.Lease = nil
	sc := cell.Scope{Namespace: "demo", Class: "__kv__", ID: "mixed"}
	platform := control.ScopeFor(sc.Namespace)
	for _, scope := range []cell.Scope{platform, sc} {
		rr := do(t, owner.Handler(), http.MethodPost, "/v1/internal/claim", "tok", []byte(`{"scope":"`+scope.String()+`"}`))
		if rr.Code != http.StatusOK {
			t.Fatal(rr.Body.String())
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	transport := peer.NewStreamTransport(owner.Cfg.TokenPeer, 2, 4)
	shipper := peer.NewShipBatcher(transport, 256, 4<<20, time.Millisecond, 1, 1, 0, 0)
	shipper.Start(ctx)
	defer func() { cancel(); shipper.Stop() }()
	owner.PeerShipper = shipper
	up := upload.New(owner.Replica, owner.Log, 256, 1<<20, time.Hour)
	sp, err := upload.OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	up.SetSpool(sp)
	owner.Uploader = up
	first := nativeTestFile(t, 1, 1, []byte("first"))
	if err := up.EnqueueSpool(ctx, platform, 1, first); err != nil {
		t.Fatal(err)
	}
	commit := func(raw []byte, peer string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/internal/commit_binary?scope="+sc.String()+"&epoch=1&pipelined=1&base=1", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+testRoleJWT(t, "internal"))
		req.Header.Set("x-cellhive-followers", peer)
		rr := httptest.NewRecorder()
		owner.Handler().ServeHTTP(rr, req)
		return rr
	}
	second := nativeTestFile(t, 2, 2, []byte("second"))
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- commit(second, peerHTTP.URL) }()
	if rr := commit(first, ""); rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(`"bucket-spool"`)) {
		t.Fatalf("first ACK: %d %s", rr.Code, rr.Body.String())
	}
	if rr := <-done; rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(`"fleet"`)) {
		t.Fatalf("second ACK: %d %s", rr.Code, rr.Body.String())
	}
	for _, scope := range []cell.Scope{platform, sc} {
		segs, err := owner.Replica.Restore(ctx, scope, 1)
		if err != nil || len(segs) != 1 || !bytes.Equal(segs[0].Raw, first) {
			t.Fatalf("missing bucket predecessor %v: count=%d err=%v", scope, len(segs), err)
		}
	}
	segs, err := follower.Spool.Segments(sc, 1)
	if err != nil || len(segs) != 1 || !bytes.Equal(segs[0], second) {
		t.Fatalf("missing follower continuation: count=%d err=%v", len(segs), err)
	}
}
