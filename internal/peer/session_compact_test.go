package peer

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/purge"
	"cellhive/internal/replica"
	"cellhive/internal/restore"

	_ "github.com/mattn/go-sqlite3"
)

func TestCompactActiveSessionPreservesCursorsAndConcurrentSuffix(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "tenant", Class: "kv", ID: "name"}
	const session = "hot"
	dir := s.sessionDir(session)
	appendTx := func(tx uint64) {
		t.Helper()
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte{byte(tx)})
		if _, _, err := s.AppendBatchSession(t.Context(), session, sc, 2, [][]byte{seg}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint64(1); i <= 6; i++ {
		appendTx(i)
	}
	_, next, offset, err := s.TailScopePage(session, sc.String(), 0, 6, 0, 1, 0)
	if err != nil || next != 1 {
		t.Fatalf("initial cursor %d %v", next, err)
	}
	path := filepath.Join(dir, sessionLogName)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("bucket unavailable")
	if err := s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) { return nil, unavailable }); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, original) {
		t.Fatal("changed file on failed proof", err)
	}
	if err := s.compact(t.Context(), dir, 1, func(_ context.Context, k cell.Scope, e uint64, segs [][]byte) ([]int, error) {
		if k != sc || e != 2 {
			t.Fatal("wrong scope/epoch")
		}
		appendTx(7)
		return []int{1, 2, 4, 4, 0, 0}, nil
	}); err != nil {
		t.Fatal(err)
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if head, err := s.Head(session); head != 7 || err != nil {
		t.Fatalf("restart head %d %v", head, err)
	}
	records, next, offset, err := s.TailScopePage(session, sc.String(), next, 6, offset, 2, 0)
	if err != nil || len(records) != 0 || next != 4 {
		t.Fatalf("skip verified prefix %d %v", next, err)
	}
	records, next, _, err = s.TailScopePage(session, sc.String(), next, 6, offset, 10, 0)
	if err != nil || len(records) != 2 || next != 6 || records[0].Sequence != 5 {
		t.Fatalf("live suffix %d %v", next, err)
	}
	appendTx(8)
	if err := s.compact(t.Context(), dir, 1, func(context.Context, cell.Scope, uint64, [][]byte) ([]int, error) {
		return []int{2, 2, 0, 0}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if final, err := s.Seal(session); err != nil || final != 8 {
		t.Fatalf("seal %d %v", final, err)
	}
	page, err := s.TailPage(session, 2, 10, 0)
	if err != nil || len(page) != 1 || !page[0].BucketCovered || page[0].Sequence != 6 {
		t.Fatalf("checkpoint %+v %v", page, err)
	}
	page, err = s.TailPage(session, 6, 10, 0)
	if err != nil || len(page) != 2 || page[0].Sequence != 7 || page[1].Sequence != 8 {
		t.Fatalf("sealed suffix %+v %v", page, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[20] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.TailPage(session, 0, 10, 0); err == nil {
		t.Fatal("corrupt checkpoint accepted")
	}
}

func TestSessionBackpressurePreservesPriorACK(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sc := cell.Scope{Namespace: "n", Class: "kv", ID: "k"}
	seg := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("kept"))
	path, _, err := s.AppendBatchSession(t.Context(), "full", sc, 1, [][]byte{seg})
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	s.maxSessionBytes = info.Size()
	if _, _, err = s.AppendBatchSession(t.Context(), "full", sc, 1, [][]byte{seg}); !errors.Is(err, ErrSessionCapacity) {
		t.Fatal("full spool acknowledged")
	}
	if seq, _, err := scanSessionState(path); err != nil || seq != 1 {
		t.Fatalf("original frame %d %v", seq, err)
	}
}

func TestCompactSessionTrimsVerifiedRangesAroundBrokenScope(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	healthy := cell.Scope{Namespace: "n", Class: "kv", ID: "healthy"}
	broken := cell.Scope{Namespace: "n", Class: "kv", ID: "broken"}
	appendFrame := func(scope cell.Scope, tx uint64) {
		t.Helper()
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte("value"))
		if _, _, err := s.AppendBatchSession(t.Context(), "mixed", scope, 7, [][]byte{seg}); err != nil {
			t.Fatal(err)
		}
	}
	appendFrame(healthy, 1)
	appendFrame(broken, 5)
	appendFrame(healthy, 2)
	lost := errors.New("replica: continuation at txid 5 has no complete predecessor")
	err = s.compact(t.Context(), s.sessionDir("mixed"), 1, func(_ context.Context, scope cell.Scope, _ uint64, _ [][]byte) ([]int, error) {
		if scope == broken {
			return []int{1}, lost // Results accompanying an error cannot prove coverage.
		}
		return []int{1, 2}, nil
	})
	if !errors.Is(err, lost) {
		t.Fatalf("lost proof error: %v", err)
	}
	fragments, err := s.TailOpenPage("mixed", 0, 3, 10, 0)
	if err != nil || len(fragments) != 1 || !fragments[0].BucketCovered || fragments[0].Sequence != 1 {
		t.Fatalf("expected a checkpoint for only the verified prefix: %+v, %v", fragments, err)
	}
	fragments, err = s.TailOpenPage("mixed", 1, 3, 10, 0)
	if err != nil || len(fragments) != 1 || fragments[0].Scope != broken.String() {
		t.Fatalf("expected the unverified record: %+v, %v", fragments, err)
	}
	fragments, err = s.TailOpenPage("mixed", 2, 3, 10, 0)
	if err != nil || len(fragments) != 1 || !fragments[0].BucketCovered || fragments[0].Sequence != 3 {
		t.Fatal("missing independent coverage", err)
	}
}

func TestNamespacePurgeUnblocksMixedFollowerSession(t *testing.T) {
	ctx := t.Context()
	spool, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	cron := cell.Scope{Namespace: "deleted", Class: cell.CronClass, ID: "job"}
	kv := cell.Scope{Namespace: "live", Class: "__kv__", ID: "cache"}
	const session = "mixed-purge"
	base := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 1}, []byte("base"))
	delta := nativePeerFile(ltx.Header{StartTxID: 2, EndTxID: 2}, []byte("delta"))
	if _, _, err := rep.Append(ctx, cron, 8, base); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rep.Append(ctx, kv, 1, base); err != nil {
		t.Fatal(err)
	}
	if _, err := spool.AppendSessionGroup(ctx, session, []SessionAppend{
		{Scope: cron, Epoch: 8, Segments: [][]byte{delta}},
		{Scope: kv, Epoch: 1, Segments: [][]byte{base}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := spool.compact(ctx, spool.sessionDir(session), 1, rep.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	if tail, err := spool.TailOpenPage(session, 0, 2, 10, 0); err != nil || len(tail) != 1 || tail[0].Scope != cron.String() || tail[0].BucketCovered {
		t.Fatalf("unproven Cron frames must remain: %+v, %v", tail, err)
	}

	p := &purge.Purger{Bucket: b, RetireCron: rep.RetireCronForPurge}
	if done, err := p.Run(ctx, cron.Namespace, ""); err != nil || !done {
		t.Fatalf("purge: done=%v err=%v", done, err)
	}
	follower := replica.New(b)
	if err := spool.compact(ctx, spool.sessionDir(session), 1, follower.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	if tail, err := spool.TailOpenPage(session, 0, 2, 10, 0); err != nil || len(tail) != 1 || !tail[0].BucketCovered || tail[0].Sequence != 2 {
		t.Fatalf("both records should be reclaimed: %+v, %v", tail, err)
	}
	if _, _, err := follower.Append(ctx, cron, 8, delta); !errors.Is(err, replica.ErrResourceDeleted) {
		t.Fatalf("old writer must not recreate retired payloads: %v", err)
	}
	if _, _, err := follower.Append(ctx, cron, 9, base); err != nil {
		t.Fatalf("new incarnation must remain writable: %v", err)
	}
	if matched, err := follower.VerifyFollowerSegments(ctx, cron, 10, [][]byte{base}); err != nil || len(matched) != 1 || matched[0] != 0 {
		t.Fatalf("retirement must not cover future epochs: %v, %v", matched, err)
	}
}

func TestSessionRolloverKeepsUnverifiedFramesAndNewACKs(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "rollover"
	broken := cell.Scope{Namespace: "n", Class: "kv", ID: "broken"}
	healthy := cell.Scope{Namespace: "n", Class: "kv", ID: "healthy"}
	frame := func(scope cell.Scope, tx uint64) SessionAppend {
		return SessionAppend{Scope: scope, Epoch: 7, Segments: [][]byte{nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte{byte(tx)})}}
	}
	dbPath := filepath.Join(t.TempDir(), "source.db")
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sqlFrame := func(tx uint64, statement string) SessionAppend {
		t.Helper()
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
		image, err := os.ReadFile(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		return SessionAppend{Scope: healthy, Epoch: 7, Segments: [][]byte{
			nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, image),
		}}
	}
	base := sqlFrame(1, "CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT); INSERT INTO kv VALUES ('deleted', 'old')")
	update := sqlFrame(2, "INSERT INTO kv VALUES ('kept', 'new')")
	del := sqlFrame(3, "DELETE FROM kv WHERE key = 'deleted'")
	old := []SessionAppend{frame(broken, 5), base}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	for _, item := range old {
		if _, _, err := rep.Append(t.Context(), item.Scope, item.Epoch, item.Segments[0]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AppendSessionGroup(t.Context(), session, old); err != nil {
		t.Fatal(err)
	}
	// Force the next group over the old limit while keeping that same group
	// within an empty physical generation.
	batchSize := int64(len(encodeSessionRecord(3, healthy.String(), 7, update.Segments)) +
		len(encodeSessionRecord(4, healthy.String(), 7, del.Segments)))
	info, err := os.Stat(filepath.Join(s.sessionDir(session), sessionLogName))
	if err != nil {
		t.Fatal(err)
	}
	limit := max(info.Size(), batchSize+prefixSize)
	s.maxSessionBytes = limit
	if err := s.compact(t.Context(), s.sessionDir(session), 1, rep.VerifyFollowerSegments); err == nil ||
		!strings.Contains(err.Error(), "session=rollover scope=n/kv/broken epoch=7: replica: continuation at txid 5 has no complete predecessor") {
		t.Fatalf("expected contextual predecessor failure, got %v", err)
	}
	seqs, err := s.AppendSessionGroup(t.Context(), session, []SessionAppend{update, del})
	if err != nil || len(seqs) != 2 || seqs[0] != 3 || seqs[1] != 4 {
		t.Fatalf("new ACKs %v, %v", seqs, err)
	}
	s, err = NewSpool(s.Dir)
	if err != nil {
		t.Fatal(err)
	}
	s.maxSessionBytes = limit
	if head, err := s.Head(session); err != nil || head != 4 {
		t.Fatalf("restart head %d, %v", head, err)
	}
	if _, err := s.AppendSessionGroup(t.Context(), session, []SessionAppend{frame(healthy, 4)}); err == nil {
		t.Fatal("accepted a third log while the retained log was still pending")
	}
	var next uint64
	var offset int64
	var scoped []SessionFragment
	for next < 4 {
		page, cursor, pos, err := s.TailScopePage(session, healthy.String(), next, 4, offset, 1, 0)
		if err != nil || cursor <= next {
			t.Fatalf("scope cursor %d after %d: %v", cursor, next, err)
		}
		next, offset = cursor, pos
		scoped = append(scoped, page...)
	}
	if len(scoped) != 2 || scoped[0].Sequence != 3 || scoped[1].Sequence != 4 ||
		!bytes.Equal(scoped[1].Segments[0], del.Segments[0]) {
		t.Fatalf("scoped tail did not preserve newer writes: %+v", scoped)
	}
	if head, err := s.Seal(session); err != nil || head != 4 {
		t.Fatalf("seal %d, %v", head, err)
	}
	for after := uint64(0); after < 4; after++ {
		p, err := s.TailPage(session, after, 1, 0)
		if err != nil || len(p) != 1 || p[0].Sequence != after+1 {
			t.Fatalf("recovery page after %d: %+v, %v", after, p, err)
		}
		if after == 1 && !p[0].BucketCovered {
			t.Fatal("verified frame was replayed")
		}
		if after == 0 && (p[0].Scope != broken.String() || !bytes.Equal(p[0].Segments[0], old[0].Segments[0])) {
			t.Fatal("lost original unverified frame")
		}
		if p[0].Scope == healthy.String() && after > 1 {
			if _, _, err := rep.Append(t.Context(), healthy, 7, p[0].Segments[0]); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.Reclaim(session); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.sessionDir(session), previousLogName)); err != nil {
		t.Fatalf("deferred reclaim removed the unverified predecessor: %v", err)
	}
	segments, err := replica.New(b).Restore(t.Context(), healthy, 7)
	if err != nil {
		t.Fatal(err)
	}
	var raw [][]byte
	for _, seg := range segments {
		raw = append(raw, seg.Raw)
	}
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if txid, err := restore.ApplyFile(restoredPath, raw); err != nil || txid != 3 {
		t.Fatalf("cold recovery cut %d: %v", txid, err)
	}
	restored, err := sql.Open("sqlite3", restoredPath+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	var value string
	if err := restored.QueryRow("SELECT value FROM kv WHERE key = 'kept'").Scan(&value); err != nil || value != "new" {
		t.Fatalf("cold recovery lost put %q: %v", value, err)
	}
	if err := restored.QueryRow("SELECT value FROM kv WHERE key = 'deleted'").Scan(&value); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cold recovery lost delete: %v", err)
	}

	// Once a verifiable baseline is available, the predecessor can be retired
	// even though the session is already sealed.
	baseline := nativePeerFile(ltx.Header{StartTxID: 1, EndTxID: 4}, []byte("baseline"))
	if _, _, err := rep.Append(t.Context(), broken, 7, baseline); err != nil {
		t.Fatal(err)
	}
	if err := s.compact(t.Context(), s.sessionDir(session), 1, rep.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.sessionDir(session), previousLogName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("proof did not complete the deferred reclaim: %v", err)
	}
}

func TestRolloverRetriesFailedDirectorySync(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "rollover-sync"
	scope := cell.Scope{Namespace: "n", Class: "kv", ID: "key"}
	appendTx := func(tx uint64) error {
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte("value"))
		_, _, err := s.AppendBatchSession(t.Context(), session, scope, 1, [][]byte{seg})
		return err
	}
	if err := appendTx(1); err != nil {
		t.Fatal(err)
	}
	if err := appendTx(2); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(s.sessionDir(session), sessionLogName))
	if err != nil {
		t.Fatal(err)
	}
	s.maxSessionBytes = info.Size()
	syncErr := errors.New("directory sync failed")
	sync := s.syncDir
	calls := 0
	s.syncDir = func(path string) error {
		calls++
		if calls == 2 || calls == 3 {
			return syncErr // Rollover publication and the first append retry.
		}
		return sync(path)
	}
	if err := appendTx(3); !errors.Is(err, syncErr) {
		t.Fatalf("rollover acknowledged without publishing its directory entry: %v", err)
	}
	if err := appendTx(3); !errors.Is(err, syncErr) {
		t.Fatalf("append retry acknowledged without syncing its directory: %v", err)
	}
	if err := appendTx(3); err != nil {
		t.Fatal(err)
	}
	if final, err := s.Seal(session); err != nil || final != 3 {
		t.Fatalf("final after retry: %d, %v", final, err)
	}
	page, err := s.Tail(session, 0)
	if err != nil || len(page) != 3 || page[2].Sequence != 3 {
		t.Fatalf("retry changed the retained sequence: len=%d, err=%v", len(page), err)
	}
}

func TestRolloverCompactionProvesBatchAcrossFiles(t *testing.T) {
	s, err := NewSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const session = "bucket-batch"
	scope := cell.Scope{Namespace: "n", Class: "kv", ID: "key"}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rep := replica.New(b)
	var raw [][]byte
	for tx := uint64(1); tx <= 3; tx++ {
		seg := nativePeerFile(ltx.Header{StartTxID: tx, EndTxID: tx}, []byte{byte(tx)})
		raw = append(raw, seg)
		path, _, err := s.AppendBatchSession(t.Context(), session, scope, 1, [][]byte{seg})
		if err != nil {
			t.Fatal(err)
		}
		if tx == 2 {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			s.maxSessionBytes = info.Size()
		}
	}
	if _, err := os.Stat(filepath.Join(s.sessionDir(session), previousLogName)); err != nil {
		t.Fatalf("fixture did not rotate: %v", err)
	}
	if _, _, err := rep.Append(t.Context(), scope, 1, raw[0]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rep.AppendBatch(t.Context(), scope, 1, raw[1:]); err != nil {
		t.Fatal(err)
	}
	if err := s.compact(t.Context(), s.sessionDir(session), 1, rep.VerifyFollowerSegments); err != nil {
		t.Fatal(err)
	}
	fragments, err := s.TailOpenPage(session, 0, 3, 10, 0)
	if err != nil || len(fragments) != 1 || !fragments[0].BucketCovered || fragments[0].Sequence != 3 {
		t.Fatalf("batch did not prove both files: len=%d err=%v", len(fragments), err)
	}
}
