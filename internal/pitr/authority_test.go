package pitr

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/owner"
)

type ownerCASFault struct {
	bucket.Bucket
	key  string
	hook func(commit func() (string, error)) (string, error)
}

func (b *ownerCASFault) CAS(ctx context.Context, key string, raw []byte, expected string) (string, error) {
	commit := func() (string, error) { return b.Bucket.CAS(ctx, key, raw, expected) }
	if key == b.key && b.hook != nil {
		hook := b.hook
		b.hook = nil
		return hook(commit)
	}
	return commit()
}

func TestArchiveOwnerCASFencesTakeoverAndReplaysLostACK(t *testing.T) {
	for _, kind := range []string{"d1", "do"} {
		t.Run(kind, func(t *testing.T) {
			for _, committed := range []bool{false, true} {
				name := "takeover-before-authorization"
				if committed {
					name = "lost-authorization-ack"
				}
				t.Run(name, func(t *testing.T) {
					testArchiveOwnerCAS(t, kind, committed)
				})
			}
		})
	}
}

func testArchiveOwnerCAS(t *testing.T, kind string, committed bool) {
	t.Helper()
	ctx := t.Context()
	b, err := bucket.NewFSBucket(t.TempDir())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	scope := cell.Scope{Namespace: "review", Class: "__d1__", ID: "one"}
	authorityScope := scope
	if kind == "do" {
		scope.Class = "Counter"
		scope.ID = base64.RawURLEncoding.EncodeToString([]byte("worker/Counter/Counter/one"))
		authorityScope = owner.DOScope("review", "worker", "Counter", 0)
	}
	fault := &ownerCASFault{Bucket: b, key: owner.Key(authorityScope)}
	oldManager := &owner.Manager{B: fault, NodeID: "old", Session: "old-session", Role: cell.RoleCellAgent, OwnerTTL: time.Minute}
	newManager := &owner.Manager{B: b, NodeID: "new", Session: "new-session", Role: cell.RoleCellAgent, OwnerTTL: time.Minute}
	claim := oldManager.Claim
	release := oldManager.Release
	claimNext := newManager.Claim
	if kind == "do" {
		claim = func(ctx context.Context, scope cell.Scope, now time.Time) (cell.Owner, error) {
			return oldManager.ClaimAs(ctx, scope, "runtime-a", "", cell.RoleDORuntime, time.Minute, now)
		}
		release = func(ctx context.Context, scope cell.Scope, epoch uint64) error {
			return oldManager.ReleaseAs(ctx, scope, "runtime-a", epoch)
		}
		claimNext = func(ctx context.Context, scope cell.Scope, now time.Time) (cell.Owner, error) {
			return newManager.ClaimAs(ctx, scope, "runtime-b", "", cell.RoleDORuntime, time.Minute, now)
		}
	}
	old, err := claim(ctx, authorityScope, time.Now())
	check(err)
	a := New(b)
	f := Authority{Manager: oldManager, Scope: authorityScope, Owner: old}
	base := fixture(t, "base", 1, 1)
	delta := fixture(t, "second", 2, 2)
	original, err := a.PublishOwned(ctx, scope, f, [][]byte{base}, time.Now())
	check(err)
	lostACK := errors.New("lost authorization response")
	var successor cell.Owner
	fault.hook = func(commit func() (string, error)) (string, error) {
		if committed {
			_, err := commit()
			check(err)
		}
		check(release(ctx, authorityScope, old.Epoch))
		successor, err = claimNext(ctx, authorityScope, time.Now())
		check(err)
		if committed {
			return "", lostACK
		}
		return commit()
	}
	_, err = a.PublishOwned(ctx, scope, f, [][]byte{delta}, time.Now())
	want := bucket.ErrPrecondition
	if committed {
		want = lostACK
	}
	if !errors.Is(err, want) || successor.Epoch <= old.Epoch {
		t.Fatalf("publication=%v successor=%+v", err, successor)
	}
	got, _, err := a.Cursor(ctx, scope)
	check(err)
	if got != original {
		t.Fatalf("unprojected cut is visible: %+v", got)
	}
	dir, err := scopeDir(scope)
	check(err)
	keys, err := a.objects.ListPrefix(ctx, dir+"index/")
	check(err)
	if len(keys) != 2 {
		t.Fatalf("staged index=%v", keys)
	}
	next := Authority{Manager: newManager, Scope: authorityScope, Owner: successor}
	check(a.replay(ctx, next))
	got, writer, err := a.Cursor(ctx, scope)
	check(err)
	if committed {
		if got.TXID != 2 || writer != f.writer() {
			t.Fatalf("missing authorized predecessor after retry: %+v writer=%+v", got, writer)
		}
	} else if got != original {
		t.Fatalf("unauthorized candidate was projected: %+v", got)
	}
}
