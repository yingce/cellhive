//go:build unix

package upload

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"cellhive/internal/cell"
)

// A FIFO at the next temp path blocks the writer inside open(2), after it
// reserves an ID and before the file can be published or acknowledged.
func TestFlushScopeBypassesBlockedSpoolDiskWrite(t *testing.T) {
	sp, err := OpenSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	fifo := sp.path(1) + ".tmp"
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	b := New(&fakeSink{}, nil, 64, 1<<20, time.Hour)
	b.SetSpool(sp)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stuck := cell.Scope{Namespace: "n", Class: "c", ID: "stuck"}
	target := cell.Scope{Namespace: "n", Class: "c", ID: "healthy"}
	first := make(chan error, 1)
	go func() { first <- b.EnqueueSpool(ctx, stuck, 1, []byte("stuck")) }()
	defer func() {
		reader, err := os.OpenFile(fifo, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		select {
		case err := <-first:
			if err == nil {
				t.Error("acknowledged FIFO as a durable file")
			}
		case <-time.After(time.Second):
			t.Error("blocked writer did not exit")
		}
	}()
	for sp.Count() == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("writer never reserved a spool slot")
		case <-time.After(time.Millisecond):
		}
	}
	healthy := make(chan error, 1)
	go func() {
		if err := b.EnqueueSpool(ctx, target, 1, []byte("healthy")); err != nil {
			healthy <- err
			return
		}
		healthy <- b.FlushScope(ctx, target)
	}()
	select {
	case err := <-healthy:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("another cell's spool I/O blocked enqueue or cold recovery")
	}
	if sp.Count() != 1 {
		t.Fatalf("remaining entries=%d, want only blocked reservation", sp.Count())
	}
}
