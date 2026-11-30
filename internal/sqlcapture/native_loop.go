package sqlcapture

import (
	"context"
	"os"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/wal"
)

// NewNativeLoop adapts native cut capture to the existing manager lifetime.
// No initial barrier is presumed durable; Snapshot must prove the staged image.
func NewNativeLoop(ctx context.Context, db *cellstore.Cell, scope cell.Scope, epoch, recovered uint64, committer Committer, maxSnapshot int64) (*Capture, error) {
	background, cancel := context.WithCancel(context.Background())
	return &Capture{nativeInit: func(ctx context.Context) (*NativeCapture, error) {
		return newNative(ctx, db, scope, epoch, recovered, committer, maxSnapshot)
	}, cell: db, scope: scope, epoch: epoch, committer: committer, cursor: wal.NewCursor(), barrier: newBarrier(0), notify: make(chan struct{}, 1), done: make(chan struct{}), backgroundCtx: background, backgroundCancel: cancel}, nil
}

func (c *Capture) InitializeNative(ctx context.Context) error {
	n, err := c.nativeInit(ctx)
	if err != nil {
		c.barrier.fail(err)
		c.backgroundCancel()
		close(c.done)
		return err
	}
	c.native = n
	return nil
}

func (c *Capture) NativeReady() <-chan struct{} { return c.native.ready }

func (c *Capture) nativeLoop(ctx context.Context) {
	defer close(c.done)
	defer c.native.Close()
	defer c.backgroundCancel()
	// Notifications drive request latency. The slower fallback observes raw
	// host writes which do not issue a ticket or notify the capture loop.
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var retryCheckpoint bool
	c.Notify() // publish the initial baseline without waiting for a fallback tick
	for {
		idle := false
		select {
		case <-ctx.Done():
			c.barrier.fail(ctx.Err())
			return
		case <-c.notify:
			if c.GroupCommitWait > 0 {
				if err := waitGroupCommit(ctx, c.notify, c.GroupCommitWait); err != nil {
					c.barrier.fail(err)
					return
				}
			}
		case <-ticker.C:
			idle = true
		}
		// Errors retain the exact pending bytes. Retrying never credits a newer
		// sample until that pending proof succeeds. Corruption stays fail-closed.
		sampled, err := c.native.poll(ctx, idle)
		if err != nil {
			timer := time.NewTimer(10 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				c.barrier.fail(ctx.Err())
				return
			case <-timer.C:
				c.Notify()
			}
			continue
		}
		if (sampled || retryCheckpoint) && c.autoCheckpointBytes > 0 {
			if info, err := os.Stat(c.cell.WALPath()); err == nil && info.Size() >= c.autoCheckpointBytes {
				retryCheckpoint = c.native.Checkpoint(ctx) != nil
			} else {
				retryCheckpoint = false
			}
		}
	}
}
