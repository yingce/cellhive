package server

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"sync"
	"time"

	"cellhive/internal/peer"
)

// orderedDispatcher serializes commit frame writes per scope by start_txid so a
// client may pipeline commits (send chunk N+1 before chunk N is acked) while the
// follower still receives frames in order. Each caller keeps its own ack future;
// only the frame write is ordered.
//
// A scope's baseline is the first start_txid it sees. Out-of-order requests are
// buffered until the missing predecessors arrive. Each frame write happens
// under the scope's lock, so writes are strictly ordered; the ack wait is
// outside the lock and therefore overlapped.
type orderedDispatcher struct {
	mu        sync.Mutex
	scopes    map[string]*scopeQueue
	closed    bool
	ttl       time.Duration
	lastSweep time.Time
}

type scopeQueue struct {
	mu        sync.Mutex
	next      uint64
	confirmed uint64
	changed   chan struct{}
	closed    bool
	ranges    map[uint64]*orderedRange
	recent    []uint64
	buf       map[uint64]*orderedRequest
	lastUsed  time.Time
}

// Keep recent confirmed identities for lost responses. Outstanding ranges
// remain retryable until proof, with backpressure on new dispatches.
const orderedWindow = 1024

type orderedRange struct {
	end    uint64
	digest [sha256.Size]byte
	proved bool
}

type orderedRequest struct {
	digest   [sha256.Size]byte
	end      uint64
	dispatch func() (<-chan peer.CommitAck, error)
	ready    chan struct{}
	future   <-chan peer.CommitAck
	err      error
}

func newOrderedDispatcher() *orderedDispatcher {
	return &orderedDispatcher{scopes: map[string]*scopeQueue{}, ttl: time.Minute}
}

// sweep evicts scopes idle past the TTL and fails their buffered requests, so a
// missing predecessor cannot stall a scope (or grow the map) forever.
func (d *orderedDispatcher) sweep(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.ttl <= 0 || now.Sub(d.lastSweep) < d.ttl/2 {
		return
	}
	d.lastSweep = now
	for key, q := range d.scopes {
		q.mu.Lock()
		idle := now.Sub(q.lastUsed) > d.ttl
		if idle {
			q.closed = true
			q.notifyConfirmed()
			for start, req := range q.buf {
				req.err = fmt.Errorf("ordered scope evicted after %s idle", d.ttl)
				close(req.ready)
				delete(q.buf, start)
			}
		}
		q.mu.Unlock()
		if idle {
			delete(d.scopes, key)
		}
	}
}

// Close releases all buffered callers.
func (d *orderedDispatcher) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	scopes := make([]*scopeQueue, 0, len(d.scopes))
	for _, q := range d.scopes {
		scopes = append(scopes, q)
	}
	d.mu.Unlock()
	for _, q := range scopes {
		q.mu.Lock()
		q.closed = true
		q.notifyConfirmed()
		for start, req := range q.buf {
			req.err = fmt.Errorf("ordered dispatcher closed")
			close(req.ready)
			delete(q.buf, start)
		}
		q.mu.Unlock()
	}
}

// Do writes one commit's frame, ordered by start_txid within its scope, and
// returns the ack future. The dispatch closure must write the frame
// synchronously and return the ack channel; it is called at most once.
func (d *orderedDispatcher) Do(ctx context.Context, key string, base, start, end uint64, digest [sha256.Size]byte, dispatch func() (<-chan peer.CommitAck, error)) (<-chan peer.CommitAck, error) {
	// Opportunistically evict idle scopes (throttled by ttl/2 inside sweep) so a
	// permanent txid gap cannot grow the map or leave buffered callers forever.
	d.sweep(time.Now())

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, fmt.Errorf("ordered dispatcher closed")
	}
	q := d.scopes[key]
	if q == nil {
		q = &scopeQueue{next: base, confirmed: base - 1, ranges: make(map[uint64]*orderedRange), buf: map[uint64]*orderedRequest{}, lastUsed: time.Now()}
		d.scopes[key] = q
	}
	d.mu.Unlock()

	q.mu.Lock()
	q.lastUsed = time.Now()
	if q.closed {
		q.mu.Unlock()
		return nil, fmt.Errorf("ordered scope closed")
	}
	if q.next == 0 || start < q.next {
		r := q.ranges[start]
		if r == nil || r.end != end || r.digest != digest {
			q.mu.Unlock()
			return nil, fmt.Errorf("ordered retry does not match dispatched range at %d", start)
		}
		future, err := dispatch()
		q.mu.Unlock()
		return future, err
	}
	if len(q.ranges)-len(q.recent)+len(q.buf) >= orderedWindow && start != q.next {
		q.mu.Unlock()
		return nil, fmt.Errorf("ordered pipeline full")
	}
	if start != q.next {
		if q.buf[start] != nil {
			q.mu.Unlock()
			return nil, fmt.Errorf("ordered commit %d already pending", start)
		}
		req := &orderedRequest{end: end, digest: digest, dispatch: dispatch, ready: make(chan struct{})}
		q.buf[start] = req
		q.mu.Unlock()
		select {
		case <-req.ready:
			return req.future, req.err
		case <-ctx.Done():
			q.mu.Lock()
			if q.buf[start] == req {
				delete(q.buf, start)
			}
			q.mu.Unlock()
			return nil, ctx.Err()
		}
	}
	if len(q.ranges)-len(q.recent) >= orderedWindow {
		q.mu.Unlock()
		return nil, fmt.Errorf("ordered pipeline full")
	}
	future, err := dispatch()
	if err == nil {
		q.ranges[start] = &orderedRange{end: end, digest: digest}
		q.next = end + 1
		for {
			next, ok := q.buf[q.next]
			if !ok {
				break
			}
			delete(q.buf, q.next)
			next.future, next.err = next.dispatch()
			close(next.ready)
			if next.err != nil {
				break
			}
			q.ranges[q.next] = &orderedRange{end: next.end, digest: next.digest}
			q.next = next.end + 1
		}
	}
	q.mu.Unlock()
	return future, err
}

// confirm releases responses only through contiguous durability proofs. A
// follower may finish a later frame while a missing predecessor is retried.
func (d *orderedDispatcher) confirm(ctx context.Context, key string, start uint64, digest [sha256.Size]byte) error {
	d.mu.Lock()
	q := d.scopes[key]
	d.mu.Unlock()
	if q == nil {
		return fmt.Errorf("ordered scope expired")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	r := q.ranges[start]
	if q.closed || r == nil || r.digest != digest {
		return fmt.Errorf("ordered proof has no matching dispatch")
	}
	r.proved = true
	previous := q.confirmed
	for q.confirmed != math.MaxUint64 {
		next := q.confirmed + 1
		head := q.ranges[next]
		if head == nil || !head.proved {
			break
		}
		q.recent = append(q.recent, next)
		if len(q.recent) > orderedWindow {
			delete(q.ranges, q.recent[0])
			q.recent = q.recent[1:]
		}
		q.confirmed = head.end
	}
	if previous != q.confirmed {
		q.notifyConfirmed()
	}
	for r.end > q.confirmed {
		if q.closed {
			return fmt.Errorf("ordered scope closed")
		}
		if q.changed == nil {
			q.changed = make(chan struct{})
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			q.mu.Lock()
			return ctx.Err()
		}
		q.mu.Lock()
	}
	return nil
}

// Called with q.mu held. In-order ACKs do not allocate a wakeup channel.
func (q *scopeQueue) notifyConfirmed() {
	if q.changed != nil {
		close(q.changed)
		q.changed = nil
	}
}
