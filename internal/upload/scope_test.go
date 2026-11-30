package upload

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cellhive/internal/cell"
)

type scopeSink func(context.Context, cell.Scope, [][]byte) error

func (f scopeSink) AppendBatch(ctx context.Context, sc cell.Scope, _ uint64, segs [][]byte) (string, string, error) {
	return "", "", f(ctx, sc, segs)
}

// A busy shard is deliberately shared by the two scopes. Recovery must be
// able to take the queued entry without waiting for the unrelated sink call.
func TestFlushScopeBypassesStalledShard(t *testing.T) {
	for _, spooled := range []bool{true, false} {
		name := "memory"
		if spooled {
			name = "spool"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			busy := cell.Scope{Namespace: "n", Class: "c", ID: "busy"}
			target := cell.Scope{Namespace: "n", Class: "c", ID: "target"}
			entered := make(chan struct{})
			release := make(chan struct{})
			var targetSegments atomic.Int32
			b := New(scopeSink(func(ctx context.Context, sc cell.Scope, segs [][]byte) error {
				if sc == busy {
					close(entered)
					<-release
				}
				if sc == target {
					targetSegments.Add(int32(len(segs)))
				}
				return nil
			}), nil, 1, 1<<20, time.Hour)
			if spooled {
				sp, err := OpenSpool(t.TempDir(), 0)
				if err != nil {
					t.Fatal(err)
				}
				b.SetSpool(sp)
			}
			b.Start(ctx)
			defer func() { close(release); cancel(); b.Stop() }()
			b.Enqueue(ctx, busy, 1, []byte("busy"))
			<-entered
			b.Enqueue(ctx, target, 1, []byte("target"))
			proof, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			if err := b.FlushScope(proof, target); err != nil {
				t.Fatal(err)
			}
			if err := b.FlushScope(proof, target); err != nil {
				t.Fatal(err)
			}
			if got := targetSegments.Load(); got != 1 {
				t.Fatalf("target uploaded %d times", got)
			}
			if spooled && b.spool.Count() != 1 {
				t.Fatalf("spool has %d entries", b.spool.Count())
			}
			t.Cleanup(func() {
				if got := targetSegments.Load(); got != 1 {
					t.Errorf("queued duplicate uploaded: %d", got)
				}
			})
		})
	}
}

func TestFlushScopeJoinsInflightReplayAndRetainsFailedTail(t *testing.T) {
	dir := t.TempDir()
	sp, err := OpenSpool(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	target := cell.Scope{Namespace: "n", Class: "c", ID: "target"}
	other := cell.Scope{Namespace: "n", Class: "c", ID: "other"}
	for _, sc := range []cell.Scope{other, target} {
		if _, err := sp.Append(sc, 1, [][]byte{[]byte(sc.ID)}); err != nil {
			t.Fatal(err)
		}
	}
	sp, err = OpenSpool(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	bucketErr := errors.New("bucket unavailable")
	var targetCalls atomic.Int32
	b := New(scopeSink(func(_ context.Context, sc cell.Scope, _ [][]byte) error {
		if sc != target {
			return bucketErr
		}
		n := targetCalls.Add(1)
		if n == 1 {
			return bucketErr
		}
		once.Do(func() { close(entered) })
		<-release
		return nil
	}), nil, 64, 1<<20, time.Hour)
	b.SetSpool(sp)
	if err := b.FlushScope(t.Context(), target); !errors.Is(err, bucketErr) || sp.Count() != 2 {
		t.Fatalf("failure lost: err=%v count=%d", err, sp.Count())
	}
	bg := make(chan struct{})
	go func() { b.replayOnce(t.Context()); close(bg) }()
	<-entered
	join, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	err = b.FlushScope(join, target)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("concurrent replay bypassed: %v", err)
	}
	close(release)
	<-bg
	if err := b.FlushScope(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if n := targetCalls.Load(); n != 2 || sp.Count() != 1 {
		t.Fatalf("target calls=%d remaining=%d", n, sp.Count())
	}
}

func TestFlushScopeWaitsForActiveLiveGroup(t *testing.T) {
	sc := cell.Scope{Namespace: "n", Class: "c", ID: "active"}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	b := New(scopeSink(func(_ context.Context, _ cell.Scope, segs [][]byte) error {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil
	}), nil, 1, 1<<20, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	b.Start(ctx)
	defer func() { cancel(); b.Stop() }()
	b.Enqueue(ctx, sc, 1, []byte("first"))
	<-entered
	b.Enqueue(ctx, sc, 1, []byte("second"))
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	err := b.FlushScope(short, sc)
	stop()
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("skipped active group: %v", err)
	}
	if err := b.FlushScope(ctx, sc); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("calls=%d", n)
	}
}

func TestFlushScopeQuarantineOnlyBlocksKnownOwner(t *testing.T) {
	dir := t.TempDir()
	sp, err := OpenSpool(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	bad := cell.Scope{Namespace: "n", Class: "c", ID: "bad"}
	clean := cell.Scope{Namespace: "n", Class: "c", ID: "clean"}
	id, err := sp.Append(bad, 1, [][]byte{[]byte("damaged")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(sp.path(id), int64(len(encodeSpoolEntry(id, bad, 1, [][]byte{[]byte("damaged")}))-1)); err != nil {
		t.Fatal(err)
	}
	if _, err := sp.Load(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		b := New(&fakeSink{}, nil, 64, 1<<20, time.Hour)
		b.SetSpool(sp)
		for _, flush := range []func(context.Context, cell.Scope) error{b.FlushScope, b.FlushLocalOnly} {
			if err := flush(t.Context(), clean); err != nil {
				t.Fatal(err)
			}
			if err := flush(t.Context(), bad); err == nil {
				t.Fatal("quarantined scope accepted")
			}
		}
		sp, err = OpenSpool(dir, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestFlushScopeCannotForgetFailedMemoryOnlyUpload(t *testing.T) {
	sc := cell.Scope{Namespace: "n", Class: "c", ID: "lost"}
	b := New(&errSink{}, nil, 64, 1<<20, time.Hour)
	b.Enqueue(t.Context(), sc, 1, []byte("unproven"))
	// Simulate a canceled worker. It records this as a terminal unspooled drop.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b.flushGroup(ctx, []item{<-b.shards[0].ch})
	if err := b.FlushScope(t.Context(), sc); err == nil {
		t.Fatal("accepted a scope with dropped writes")
	}
	sc.ID = "clean"
	if err := b.FlushScope(t.Context(), sc); err != nil {
		t.Fatal(err)
	}
}

func TestFleetTransitionFlushesLocalOnlyPredecessor(t *testing.T) {
	ctx := t.Context()
	sc := cell.Scope{Namespace: "tenant", Class: "__kv__", ID: "main"}
	sink := &fakeSink{}
	b := New(sink, nil, 64, 1<<20, time.Hour)
	sp, err := OpenSpool(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	b.SetSpool(sp)
	if err := b.EnqueueSpool(ctx, sc, 1, []byte("before-peer-discovery")); err != nil {
		t.Fatal(err)
	}
	if err := b.FlushLocalOnly(ctx, sc); err != nil {
		t.Fatal(err)
	}
	if sink.segments != 1 || sp.Count() != 0 {
		t.Fatalf("at transition: uploaded=%d pending=%d", sink.segments, sp.Count())
	}
	b.Enqueue(ctx, sc, 1, []byte("follower-acked"))
	if err := b.FlushLocalOnly(ctx, sc); err != nil {
		t.Fatal(err)
	}
	if sink.segments != 1 || sp.Count() != 1 {
		t.Fatalf("steady fleet: uploaded=%d pending=%d", sink.segments, sp.Count())
	}
}

func TestFlushLocalOnlyRejectsUnidentifiedSpool(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "00000000000000000001.spool"), []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	sp, err := OpenSpool(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	b := New(&fakeSink{}, nil, 64, 1<<20, time.Hour)
	b.SetSpool(sp)
	if err := b.FlushLocalOnly(t.Context(), cell.Scope{Namespace: "n", Class: "c", ID: "other"}); err == nil {
		t.Fatal("unidentified spool was accepted as remote proof")
	}
}
