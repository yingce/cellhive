package peer

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/replica"
)

// A sealed, rolled-over session containing two deleted Cron tails must not
// reclaim a live neighbour merely because both Cron epochs were retired.
func TestRetiredCronMixedRollover(t *testing.T) {
	ctx := t.Context()
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	const session = "old"
	dir := s.sessionDir(session)
	var appends []SessionAppend
	for i, tx := range []uint64{62477, 47297} {
		sc := cell.Scope{Namespace: []string{"shop", "pay"}[i], Class: cell.CronClass, ID: "timer"}
		o := cell.Owner{Epoch: []uint64{10, 7}[i], Node: "node", Session: session, Liveness: "node-lease", Role: cell.RoleCellAgent}
		raw, err := cell.MarshalOwner(o)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = b.Put(ctx, sc.Key()+"/own.json", raw); err != nil {
			t.Fatal(err)
		}
		delta := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte("orphan"))
		if _, _, err = rep.Append(ctx, sc, o.Epoch, delta); err != nil {
			t.Fatal(err)
		}
		appends = append(appends, SessionAppend{Scope: sc, Epoch: o.Epoch, Segments: [][]byte{delta}})
	}
	if _, err = s.AppendSessionGroup(ctx, session, appends); err != nil {
		t.Fatal(err)
	}
	live := cell.Scope{Namespace: "active", Class: "__kv__", ID: "db"}
	base := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("live"))
	info, err := os.Stat(filepath.Join(dir, sessionLogName))
	if err != nil {
		t.Fatal(err)
	}
	s.maxSessionBytes = max(info.Size(), prefixSize+int64(len(encodeSessionRecord(3, live.String(), 1, [][]byte{base}))))
	if _, _, err = s.AppendBatchSession(ctx, session, live, 1, [][]byte{base}); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Seal(session); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if err = s.Reclaim(session); err != nil {
		t.Fatal(err)
	}
	for _, a := range appends {
		var gap *replica.MissingPredecessor
		if err = s.compact(ctx, dir, 1, rep.VerifyFollowerSegments); !errors.As(err, &gap) {
			t.Fatalf("expected gap: %v", err)
		}
		if err = rep.BackfillCronRetirement(ctx, a.Scope, true, func(cell.Owner, string, uint64) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.compact(ctx, dir, 1, rep.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	tail, seq, offset, err := s.TailScopePage(session, live.String(), 0, 3, 0, 256, 0)
	if err != nil {
		t.Fatal(err)
	}
	if seq == 2 {
		tail, seq, _, err = s.TailScopePage(session, live.String(), seq, 3, offset, 256, 0)
	}
	if err != nil || seq != 3 || len(tail) != 1 || tail[0].Sequence != 3 {
		t.Fatal("unverified live tail lost", seq, err)
	}
	if _, _, err = rep.Append(ctx, live, 1, base); err != nil {
		t.Fatal(err)
	}
	if err = s.compact(ctx, dir, 1, rep.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{sessionLogName, previousLogName, reclaimPendingName} {
		if _, err = os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal(name, err)
		}
	}
	if _, _, err = s.AppendBatchSession(ctx, session, live, 1, [][]byte{base}); !errors.Is(err, ErrSessionSealed) {
		t.Fatal(err)
	}
}
