package cellcapture

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/replica"
)

type streamingRecoveryBucket struct {
	*bucket.FSBucket
	opens atomic.Int32
	live  atomic.Int32
}

func (b *streamingRecoveryBucket) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, ".ltx") {
		return nil, "", errors.New("unexpected whole-object LTX read")
	}
	return b.FSBucket.Get(ctx, key)
}

func (b *streamingRecoveryBucket) OpenReader(ctx context.Context, key string) (io.ReadCloser, int64, string, error) {
	if b.opens.Add(1) == 1 {
		return nil, 0, "", bucket.ErrNotFound // GC retired an input during this attempt.
	}
	if b.live.Add(1) != 1 {
		b.live.Add(-1)
		return nil, 0, "", errors.New("multiple LTX streams open")
	}
	r, size, etag, err := b.FSBucket.OpenReader(ctx, key)
	if err != nil {
		b.live.Add(-1)
		return nil, 0, "", err
	}
	return &trackedRecoveryReader{r, &b.live}, size, etag, nil
}

type trackedRecoveryReader struct {
	io.ReadCloser
	live *atomic.Int32
}

func (r *trackedRecoveryReader) Close() error {
	r.live.Add(-1)
	return r.ReadCloser.Close()
}

func TestImageRecoveryStreamsAndReplansMissingInput(t *testing.T) {
	fs, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := &streamingRecoveryBucket{FSBucket: fs}
	r := ImageRecovery{
		Replica: replica.New(b),
		Replay:  func(context.Context, cell.Scope) error { return nil },
		Verify:  func(context.Context, cell.Scope) error { return nil },
	}
	sc := cell.Scope{Namespace: "test", Class: "recovery", ID: "stream"}
	page := bytes.Repeat([]byte{'s'}, 512)
	raw, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: 1, MaxTXID: 17}, []ltx.WALPage{{PageNo: 1, Data: page}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.Replica.Append(t.Context(), sc, 3, raw); err != nil {
		t.Fatal(err)
	}
	const lastTXID = 47
	for tx := uint64(18); tx <= lastTXID; tx++ {
		page[0] = byte(tx)
		delta, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: 512, Commit: 1, MinTXID: tx, MaxTXID: tx}, []ltx.WALPage{{PageNo: 1, Data: page}})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = r.Replica.Append(t.Context(), sc, 3, delta); err != nil {
			t.Fatal(err)
		}
	}
	dest := filepath.Join(t.TempDir(), "restored.db")
	position, err := r.Recover(t.Context(), sc, dest)
	if err != nil || position != (cell.LTXPosition{Epoch: 3, TXID: lastTXID}) || b.opens.Load() != 32 || b.live.Load() != 0 {
		t.Fatalf("position=%+v opens=%d error=%v", position, b.opens.Load(), err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, page) {
		t.Fatalf("unexpected published image, err=%v", err)
	}

	// A missing authority record during finalization is terminal. Replanning
	// reads must never invoke a failed publication callback again.
	calls := 0
	r.Finalize = func(context.Context, string, uint64) error {
		calls++
		return bucket.ErrNotFound
	}
	if _, err = r.Recover(t.Context(), sc, dest); !errors.Is(err, bucket.ErrNotFound) || calls != 1 {
		t.Fatalf("finalization calls=%d err=%v", calls, err)
	}
}
