// Package recovery collects acknowledged writes from surviving followers after
// a node loss (docs/cell-protocol.md §6). It runs before a new owner restores.
package recovery

import (
	"context"
	"errors"
	"fmt"

	"cellhive/internal/cell"
	"cellhive/internal/lease"
	"cellhive/internal/ltx"
	"cellhive/internal/nodelog"
	"cellhive/internal/peer"
	"cellhive/internal/replica"
)

// Manager performs follower-seal recovery.
type Manager struct {
	Lease *lease.Manager
	// Only the startup process holding its instance flock may enable this.
	LocalInstanceLocked bool
	Replica             *replica.Manager
	Peer                peer.Transport
	Sealed              peer.RecoveryTransport
}

// New creates a recovery manager.
func New(r *replica.Manager, p peer.Transport) *Manager {
	m := &Manager{Replica: r, Peer: p}
	if sealed, ok := p.(peer.RecoveryTransport); ok {
		m.Sealed = sealed
	}
	return m
}

// Collect fetches every segment held by the given followers and uploads them to
// the object store under their scope/epoch prefix. It returns the number of
// segments collected. Followers that are unreachable are skipped (best effort);
// an error is returned only when nothing could be collected and a follower
// failed.
func (m *Manager) Collect(ctx context.Context, followers []string) (int, error) {
	total := 0
	var lastErr error
	for _, f := range followers {
		held, err := m.Peer.Held(ctx, f)
		if err != nil {
			// An unreachable follower means segments it holds may be missing;
			// the caller must not seal the session (it will retry later).
			lastErr = fmt.Errorf("recovery: follower %s unreachable: %w", f, err)
			continue
		}
		for _, h := range held {
			sc, err := cell.ParseScope(h.Scope)
			if err != nil {
				lastErr = err
				continue
			}
			if _, err := ltx.ValidateNative(h.Segment); err != nil {
				lastErr = err
				continue
			}
			retired, err := m.Replica.EpochRetired(ctx, sc, h.Epoch)
			if err != nil {
				lastErr = err
				continue
			}
			if retired {
				continue
			}
			if _, _, err := m.Replica.Append(ctx, sc, h.Epoch, h.Segment); err != nil {
				if errors.Is(err, replica.ErrResourceDeleted) {
					continue
				}
				lastErr = fmt.Errorf("recovery: append %s: %w", h.Scope, err)
				continue
			}
			total++
		}
	}
	if lastErr != nil {
		// Partial collection is not a successful recovery: report it (and never
		// seal) so the acked-but-unuploaded segments are retried.
		return total, fmt.Errorf("recovery: incomplete collect: %w", lastErr)
	}
	return total, nil
}

// collectSealed freezes each follower session and uploads its contiguous tail.
// Recovery fails closed unless every recorded follower can be sealed and read
// through the final sequence it reported.
func (m *Manager) collectSealed(ctx context.Context, rec nodelog.Record, nl *nodelog.Manager) (int, map[string]uint64, error) {
	if m.Sealed == nil {
		return 0, nil, fmt.Errorf("recovery: peer transport lacks seal/tail support")
	}
	total := 0
	covered := make(map[string]uint64, len(rec.Followers))
	for _, follower := range rec.Followers {
		peerCtx, addr, err := m.follower(ctx, rec, follower)
		if err != nil {
			return total, covered, err
		}
		final, err := m.Sealed.Seal(peerCtx, addr, rec.Session)
		if err != nil {
			return total, covered, fmt.Errorf("recovery: seal follower %s: %w", follower, err)
		}
		after := rec.Progress[follower]
		if after > final {
			return total, covered, fmt.Errorf("recovery: follower final regressed below durable checkpoint")
		}
		for after < final {
			fragments, err := m.Sealed.Tail(peerCtx, addr, rec.Session, after)
			if err != nil {
				return total, covered, fmt.Errorf("recovery: tail follower %s after %d: %w", follower, after, err)
			}
			if len(fragments) == 0 {
				return total, covered, fmt.Errorf("recovery: follower %s tail ended at %d want %d", follower, after, final)
			}
			batch := recoveryBatch{rep: m.Replica}
			for _, fragment := range fragments {
				if fragment.BucketCovered {
					if len(fragments) != 1 || fragment.Scope != "" || fragment.Epoch != 0 || len(fragment.Segments) != 0 || fragment.Sequence <= after || fragment.Sequence > final {
						return total, covered, fmt.Errorf("recovery: invalid follower prefix checkpoint")
					}
					after = fragment.Sequence
					continue
				}
				want := after + 1
				if fragment.Sequence != want || fragment.Sequence > final {
					return total, covered, fmt.Errorf("recovery: follower %s tail gap: got %d want %d", follower, fragment.Sequence, want)
				}
				sc, err := cell.ParseScope(fragment.Scope)
				if err != nil {
					return total, covered, err
				}
				for _, segment := range fragment.Segments {
					if err := batch.add(ctx, sc, fragment.Epoch, segment); err != nil {
						return total + batch.uploaded, covered, fmt.Errorf("recovery: append batch %s: %w", fragment.Scope, err)
					}
				}
				after = fragment.Sequence
			}
			if err := batch.flush(ctx); err != nil {
				return total + batch.uploaded, covered, fmt.Errorf("recovery: flush batch: %w", err)
			}
			total += batch.uploaded
			if err := nl.Checkpoint(ctx, rec.Node, rec.Session, follower, after); err != nil {
				return total, covered, err
			}
		}
		covered[follower] = final
	}
	return total, covered, nil
}

// RecoverLiveScope copies the acknowledged tail of one fenced DO capture scope
// out of an active cell-agent session. Other cells keep using that session.
// The DO owner must already have changed before this function is called.
func (m *Manager) RecoverLiveScope(ctx context.Context, rec nodelog.Record, scope cell.Scope) (int, error) {
	if (rec.ProtoVersion != nodelog.ProtoVersionSession && rec.ProtoVersion != nodelog.ProtoVersionIdentity) || rec.Status != nodelog.StatusOpen {
		return 0, fmt.Errorf("recovery: active session has unsupported state %s/%s", rec.ProtoVersion, rec.Status)
	}
	if len(rec.Followers) == 0 {
		return 0, fmt.Errorf("recovery: open session has no followers")
	}
	return m.copyScope(ctx, rec, scope, false)
}

// RecoverScope gates one ownership transition. Only full recovery may advance
// the global checkpoint or reclaim the immutable log.
func (m *Manager) RecoverScope(ctx context.Context, nl *nodelog.Manager, node, session string, scope cell.Scope) (int, error) {
	if err := scope.Validate(); err != nil {
		return 0, err
	}
	rec, _, err := nl.Get(ctx, node, session)
	if errors.Is(err, nodelog.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if rec.Status == nodelog.StatusSealed {
		return 0, nil
	}
	if rec.ProtoVersion != nodelog.ProtoVersionSession && rec.ProtoVersion != nodelog.ProtoVersionIdentity {
		return m.Recover(ctx, nl, node, session)
	}
	seen := make(map[string]bool, len(rec.Followers))
	for _, addr := range rec.Followers {
		if addr == "" || seen[addr] {
			return 0, fmt.Errorf("recovery: invalid or duplicate follower")
		}
		seen[addr] = true
	}
	if err = m.checkSession(ctx, node, session); err != nil {
		return 0, err
	}
	if rec.Status == nodelog.StatusOpen {
		rec, err = nl.SetStatus(ctx, node, session, nodelog.StatusRecovering)
		if err != nil {
			// Concurrent claim or background archiver may have won the CAS.
			rec, _, err = nl.Get(ctx, node, session)
			if err != nil {
				return 0, err
			}
		}
	}
	if rec.Status == nodelog.StatusSealed {
		return 0, nil
	}
	if rec.Status != nodelog.StatusRecovering || len(rec.Followers) == 0 || (rec.ProtoVersion == nodelog.ProtoVersionIdentity && len(rec.FollowerRefs) != len(rec.Followers)) {
		return 0, fmt.Errorf("recovery: invalid scoped recovery record")
	}
	n, err := m.copyScope(ctx, rec, scope, true)
	if err != nil {
		// Reclaim may race a reader after the complete session was archived.
		if latest, _, readErr := nl.Get(ctx, node, session); readErr == nil && latest.Status == nodelog.StatusSealed {
			return n, nil
		}
	}
	return n, err
}

func (m *Manager) copyScope(ctx context.Context, rec nodelog.Record, scope cell.Scope, seal bool) (int, error) {
	live, ok := m.Peer.(peer.LiveRecoveryTransport)
	if !ok || (seal && m.Sealed == nil) {
		return 0, fmt.Errorf("recovery: peer transport lacks scoped recovery support")
	}
	total := 0
	for _, follower := range rec.Followers {
		peerCtx, addr, err := m.follower(ctx, rec, follower)
		if err != nil {
			return total, err
		}
		var final uint64
		if seal {
			final, err = m.Sealed.Seal(peerCtx, addr, rec.Session)
		} else {
			final, err = live.Head(peerCtx, addr, rec.Session)
		}
		if err != nil {
			return total, fmt.Errorf("recovery: follower final %s: %w", follower, err)
		}
		if seal && rec.Progress[follower] > final {
			return total, fmt.Errorf("recovery: follower final regressed below durable checkpoint")
		}
		var after uint64
		var offset int64
		for after < final {
			fragments, next, nextOffset, err := live.TailOpen(peerCtx, addr, rec.Session, scope.String(), after, final, offset)
			if err != nil {
				return total, fmt.Errorf("recovery: follower tail %s: %w", follower, err)
			}
			if next <= after || next > final || nextOffset <= offset {
				return total, fmt.Errorf("recovery: follower %s tail did not advance correctly at %d/%d", follower, after, final)
			}
			previous := after
			batch := recoveryBatch{rep: m.Replica}
			for _, fragment := range fragments {
				if fragment.Sequence <= previous || fragment.Sequence > next || fragment.Scope != scope.String() || fragment.BucketCovered || len(fragment.Segments) == 0 {
					return total, fmt.Errorf("recovery: follower %s invalid scoped tail at %d", follower, fragment.Sequence)
				}
				previous = fragment.Sequence
				if seal && fragment.Sequence <= rec.Progress[follower] {
					continue
				}
				for _, segment := range fragment.Segments {
					if seal {
						if err := batch.add(ctx, scope, fragment.Epoch, segment); err != nil {
							return total + batch.uploaded, err
						}
						continue
					}
					if _, _, err := m.Replica.Append(ctx, scope, fragment.Epoch, segment); err != nil {
						return total, fmt.Errorf("recovery: append %s: %w", scope.String(), err)
					}
					total++
				}
			}
			if err := batch.flush(ctx); err != nil {
				return total + batch.uploaded, err
			}
			total += batch.uploaded
			after, offset = next, nextOffset
		}
	}
	return total, nil
}

// RecoverNode runs recovery for every unsealed session of a dead node. Sealed
// sessions take the fast path (graceful handoff already uploaded everything). It
// returns the number of segments collected and the number of sessions recovered.
func (m *Manager) RecoverNode(ctx context.Context, nl *nodelog.Manager, deadNode string) (segments, sessions int, err error) {
	read := nl.ListNode
	if nl.Index != nil {
		read = nl.ListPendingNode
	}
	recs, err := read(ctx, deadNode)
	if err != nil {
		return 0, 0, err
	}
	for _, rec := range recs {
		if rec.Status == nodelog.StatusSealed {
			continue
		}
		n, rerr := m.Recover(ctx, nl, deadNode, rec.Session)
		if rerr != nil {
			return segments, sessions, fmt.Errorf("recovery: node %s session %s: %w", deadNode, rec.Session, rerr)
		}
		segments += n
		sessions++
	}
	return segments, sessions, nil
}

// Recover runs the node-log recovery gate for a dead node/session:
// absent or sealed -> no-op; open/recovering -> fence, collect followers, seal.
func (m *Manager) Recover(ctx context.Context, nl *nodelog.Manager, deadNode, session string) (int, error) {
	rec, _, err := nl.Get(ctx, deadNode, session)
	if err != nil {
		if errors.Is(err, nodelog.ErrNotFound) {
			return 0, nil // session never acked past the bucket
		}
		return 0, err
	}
	if rec.Node != deadNode || rec.Session != session {
		return 0, fmt.Errorf("recovery: record identity mismatch")
	}
	if rec.Status == nodelog.StatusSealed {
		return 0, nil
	}
	if rec.ProtoVersion == nodelog.ProtoVersionIdentity && (len(rec.Followers) == 0 || len(rec.FollowerRefs) != len(rec.Followers)) {
		return 0, fmt.Errorf("recovery: invalid identified ensemble")
	}
	if err := m.checkSession(ctx, deadNode, session); err != nil {
		return 0, err
	}
	if rec.ProtoVersion != "" && rec.ProtoVersion != nodelog.ProtoVersionLegacy && rec.ProtoVersion != nodelog.ProtoVersionSession && rec.ProtoVersion != nodelog.ProtoVersionIdentity {
		return 0, fmt.Errorf("unsupported node-log protocol %q", rec.ProtoVersion)
	}
	if rec.Status != nodelog.StatusRecovering {
		if _, err := nl.SetStatus(ctx, deadNode, session, nodelog.StatusRecovering); err != nil {
			return 0, err
		}
	}
	var n int
	covered := map[string]uint64{}
	if len(rec.Followers) > 0 {
		if rec.ProtoVersion == nodelog.ProtoVersionSession || rec.ProtoVersion == nodelog.ProtoVersionIdentity {
			n, covered, err = m.collectSealed(ctx, rec, nl)
		} else {
			n, err = m.Collect(ctx, rec.Followers)
		}
	}
	if err != nil {
		return n, err
	}
	if _, err := nl.SealCovered(ctx, deadNode, session, covered); err != nil {
		return n, err
	}
	for follower := range covered {
		// Coverage is already durable in the sealed node-log. Reclamation is a
		// space optimization and must not turn a completed recovery into failure.
		if peerCtx, addr, err := m.follower(ctx, rec, follower); err == nil {
			_ = m.Sealed.Reclaim(peerCtx, addr, session)
		}
	}
	return n, nil
}
