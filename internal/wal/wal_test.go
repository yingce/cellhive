package wal_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/wal"
)

// SQLite WAL wire-format sizes, independent of the reader implementation.
const (
	walHeaderSize = 32
	frameHdrSize  = 24
)

func openCell(t *testing.T) (*cellstore.Cell, context.Context) {
	t.Helper()
	ctx := context.Background()
	s, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	c, err := s.Open(ctx, cell.Scope{Namespace: "n", Class: "__kv__", ID: "a"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx
}

func TestReadCommittedFrames(t *testing.T) {
	c, ctx := openCell(t)
	for i := 0; i < 5; i++ {
		if err := c.Put(ctx, fmt.Sprintf("k%d", i), []byte("v"), nil); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	snap, err := wal.Read(c.WALPath())
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	if snap.CommitCount < 5 {
		t.Fatalf("commit count = %d, want >= 5", snap.CommitCount)
	}
	if len(snap.Frames) == 0 {
		t.Fatalf("no committed frames")
	}
	if snap.Header.PageSize == 0 {
		t.Fatalf("page size not parsed")
	}
}

func TestCursorDetectsNewCommits(t *testing.T) {
	c, ctx := openCell(t)
	cur := wal.NewCursor()

	// Consume initial state.
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatalf("poll 1: %v", err)
	}

	// New writes must surface as committed frames.
	if err := c.Put(ctx, "later", []byte("x"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	res, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatalf("poll 2: %v", err)
	}
	if len(res.NewCommitted) == 0 {
		t.Fatalf("expected new committed frames after write")
	}
}

func TestCursorGroupsTransactions(t *testing.T) {
	c, ctx := openCell(t)
	cur := wal.NewCursor()
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatalf("baseline poll: %v", err)
	}

	for i := 0; i < 3; i++ {
		if _, err := c.PutTx(ctx, fmt.Sprintf("tx-%d", i), []byte("v"), nil); err != nil {
			t.Fatalf("put tx %d: %v", i, err)
		}
	}
	res, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(res.Transactions) != 3 {
		t.Fatalf("transactions = %d, want 3", len(res.Transactions))
	}
	flattened := 0
	for i, tx := range res.Transactions {
		if len(tx.Frames) == 0 {
			t.Fatalf("transaction %d has no frames", i)
		}
		last := tx.Frames[len(tx.Frames)-1]
		if last.DBSize == 0 || tx.DBSize != last.DBSize {
			t.Fatalf("transaction %d missing commit marker", i)
		}
		flattened += len(tx.Frames)
	}
	if flattened != len(res.NewCommitted) {
		t.Fatalf("flattened frames = %d, NewCommitted = %d", flattened, len(res.NewCommitted))
	}
}

// Physical EOF is not SQLite's committed WAL boundary. A rolled-back spilling
// transaction can leave a long valid/uncommitted tail after the next COMMIT.
// Capture-owned tickets must bind to a verified commit cut, not require EOF.
func TestCursorCommittedCutExcludesRolledBackSpill(t *testing.T) {
	c, ctx := openCell(t)
	if _, err := c.DB.ExecContext(ctx, `CREATE TABLE spill(v BLOB); PRAGMA cache_size=2; PRAGMA cache_spill=ON`); err != nil {
		t.Fatal(err)
	}
	cur := wal.NewCursor()
	defer cur.Close()
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatal(err)
	}
	tx, err := c.DB.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 0; i < 256; i++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO spill VALUES(zeroblob(4096))`); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutTx(ctx, "after-rollback", []byte("committed"), nil); err != nil {
		t.Fatal(err)
	}
	result, err := cur.Poll(c.WALPath())
	if err != nil || len(result.Transactions) != 1 {
		t.Fatalf("committed transactions=%d err=%v", len(result.Transactions), err)
	}
	info, err := os.Stat(c.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	if end := cur.Position().EndOffset(); end >= info.Size() {
		t.Fatalf("fixture did not leave a rollback tail: commit end=%d EOF=%d", end, info.Size())
	} else {
		t.Logf("verified committed cut=%d, physical EOF=%d", end, info.Size())
	}
	if bounded, err := wal.ReadThrough(c.WALPath(), cur.Position()); err != nil || uint64(len(bounded.Frames)) != cur.Position().Frames {
		t.Fatalf("authoritative cut rejected valid rollback tail: %v", err)
	}
	var rows int
	if err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM spill`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("rolled-back rows=%d err=%v", rows, err)
	}
	var value string
	if err := c.DB.QueryRowContext(ctx, `SELECT value FROM _cf_kv WHERE key='after-rollback'`).Scan(&value); err != nil || value != "committed" {
		t.Fatalf("committed row=%q err=%v", value, err)
	}
}

func TestReadThroughRejectsCorruptSampledSuffix(t *testing.T) {
	c, ctx := openCell(t)
	for _, key := range []string{"first", "last"} {
		if _, err := c.PutTx(ctx, key, []byte(key), nil); err != nil {
			t.Fatal(err)
		}
	}
	cur := wal.NewCursor()
	defer cur.Close()
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatal(err)
	}
	cut := cur.Position()
	f, err := os.OpenFile(c.WALPath(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var b [1]byte
	if _, err := f.ReadAt(b[:], cut.EndOffset()-1); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], cut.EndOffset()-1); err != nil {
		t.Fatal(err)
	}
	if _, err := wal.ReadThrough(c.WALPath(), cut); err == nil {
		t.Fatal("accepted valid prefix while sampled suffix was corrupt")
	}
}

func TestCursorReadsOnlyNewWALTail(t *testing.T) {
	c, ctx := openCell(t)
	for i := 0; i < 100; i++ {
		if _, err := c.PutTx(ctx, fmt.Sprintf("baseline-%d", i), []byte("value"), nil); err != nil {
			t.Fatalf("baseline put: %v", err)
		}
	}
	cur := wal.NewCursor()
	defer cur.Close()
	baseline, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatalf("baseline poll: %v", err)
	}
	before := cur.BytesRead()
	if _, err := c.PutTx(ctx, "new", []byte("value"), nil); err != nil {
		t.Fatalf("new put: %v", err)
	}
	res, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatalf("incremental poll: %v", err)
	}
	if len(res.Transactions) != 1 {
		t.Fatalf("transactions = %d, want 1", len(res.Transactions))
	}
	if baseline.WALOffset != 32 || baseline.WALSize != int64(len(baseline.NewCommitted))*int64(24+baseline.Header.PageSize) {
		t.Fatalf("baseline span=%d+%d", baseline.WALOffset, baseline.WALSize)
	}
	if res.WALOffset != baseline.WALOffset+baseline.WALSize || res.WALSize != int64(len(res.NewCommitted))*int64(24+res.Header.PageSize) {
		t.Fatalf("tail span=%d+%d", res.WALOffset, res.WALSize)
	}
	empty, err := cur.Poll(c.WALPath())
	if err != nil || empty.WALOffset != 0 || empty.WALSize != 0 {
		t.Fatalf("empty poll=%+v err=%v", empty, err)
	}
	delta := cur.BytesRead() - before
	frameSize := uint64(baseline.Header.PageSize + frameHdrSize)
	if delta > 4*frameSize {
		t.Fatalf("incremental bytes = %d, want <= %d", delta, 4*frameSize)
	}
}

func TestCursorDetectsCheckpoint(t *testing.T) {
	c, ctx := openCell(t)
	_ = c.Put(ctx, "a", []byte("1"), nil)

	cur := wal.NewCursor()
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatalf("initial poll: %v", err)
	}

	// Force a checkpoint (truncates/rotates the WAL).
	if err := c.Checkpoint(ctx); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	res, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatalf("poll after checkpoint: %v", err)
	}
	if !res.Checkpoint {
		t.Fatalf("checkpoint not detected (salt/truncation)")
	}
}

func TestCursorPositionSurvivesCheckpointAsValue(t *testing.T) {
	c, ctx := openCell(t)
	if err := c.Put(ctx, "before", []byte("one"), nil); err != nil {
		t.Fatal(err)
	}
	cur := wal.NewCursor()
	defer cur.Close()
	res, err := cur.Poll(c.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	before := cur.Position()
	if !before.Valid || before.EndOffset() != res.WALOffset+res.WALSize || before.Commit == 0 {
		t.Fatalf("invalid committed position: %+v", before)
	}
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatal(err)
	}
	if cur.Position() != before {
		t.Fatal("empty poll changed committed identity")
	}
	if err := c.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// No gate occurs between resetting the WAL and the next transaction.
	if err := c.Put(ctx, "after", []byte("two"), nil); err != nil {
		t.Fatal(err)
	}
	res, err = cur.Poll(c.WALPath())
	if err != nil {
		t.Fatal(err)
	}
	after := cur.Position()
	if !res.Checkpoint || len(res.Transactions) == 0 || !after.Valid || before == after {
		t.Fatalf("reset plus commit lost: old=%+v new=%+v checkpoint=%v txs=%d", before, after, res.Checkpoint, len(res.Transactions))
	}
	if before.Salt1 == after.Salt1 && before.Salt2 == after.Salt2 {
		t.Fatal("WAL salt did not rotate")
	}
	cur.Reset()
	if cur.Position().Valid {
		t.Fatal("reset retained a reusable position")
	}
}

func TestReadRejectsCorruptCommitFrame(t *testing.T) {
	c, ctx := openCell(t)
	if err := c.Put(ctx, "k", []byte("v"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	data, err := os.ReadFile(c.WALPath())
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	original, err := wal.Read(c.WALPath())
	if err != nil {
		t.Fatalf("header: %v", err)
	}
	frameSize := int(frameHdrSize) + int(original.Header.PageSize)
	total := (len(data) - walHeaderSize) / frameSize
	if total == 0 {
		t.Fatal("no frames written")
	}
	// Flip every page byte of the last frame while leaving its pgno/dbsize and
	// stored checksum untouched. A checksum-validating reader must reject it.
	off := walHeaderSize + (total-1)*frameSize + frameHdrSize
	for i := off; i < off+int(original.Header.PageSize); i++ {
		data[i] ^= 0xff
	}
	path := filepath.Join(t.TempDir(), "torn-wal")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := wal.Read(path); !errors.Is(err, wal.ErrChecksum) {
		t.Fatalf("Read(corrupt) error = %v, want wal.ErrChecksum", err)
	}
	cur := wal.NewCursor()
	defer cur.Close()
	prefix, err := cur.Poll(path)
	if err != nil {
		t.Fatal(err)
	}
	if prefix.WALOffset != 32 || prefix.WALSize != int64(len(prefix.NewCommitted)*frameSize) || prefix.WALOffset+prefix.WALSize >= int64(len(data)) {
		t.Fatalf("invalid committed prefix: offset=%d size=%d", prefix.WALOffset, prefix.WALSize)
	}
	if _, err := cur.Poll(path); !errors.Is(err, wal.ErrChecksum) {
		t.Fatalf("torn tail accepted: %v", err)
	}
	for i := off; i < off+int(original.Header.PageSize); i++ {
		data[i] ^= 0xff
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	repaired, err := cur.Poll(path)
	if err != nil {
		t.Fatal(err)
	}
	if repaired.WALOffset != prefix.WALOffset+prefix.WALSize || repaired.WALOffset+repaired.WALSize != int64(len(data)) {
		t.Fatalf("repair skipped or repeated frames: %d+%d", repaired.WALOffset, repaired.WALSize)
	}
}

func TestCursorReopensReplacedWAL(t *testing.T) {
	dir := t.TempDir()
	store, err := cellstore.New(dir)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	sc := cell.Scope{Namespace: "n", Class: "__kv__", ID: "reopen"}
	c, err := store.Open(context.Background(), sc)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := c.Put(context.Background(), "a", []byte("1"), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	cur := wal.NewCursor()
	if _, err := cur.Poll(c.WALPath()); err != nil {
		t.Fatalf("baseline poll: %v", err)
	}
	walPath := c.WALPath()
	if err := c.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Simulate SQLite unlinking the WAL on last-connection close, then a new
	// process recreating the same path.
	_ = os.Remove(walPath)
	c2, err := store.Open(context.Background(), sc)
	if err != nil {
		t.Fatalf("reopen cell: %v", err)
	}
	defer c2.Close()
	for i := 0; i < 3; i++ {
		if err := c2.Put(context.Background(), fmt.Sprintf("b%d", i), []byte("2"), nil); err != nil {
			t.Fatalf("put after reopen: %v", err)
		}
	}
	res, err := cur.Poll(c2.WALPath())
	if err != nil {
		t.Fatalf("poll replaced WAL: %v", err)
	}
	if len(res.Transactions) == 0 {
		t.Fatal("cursor stayed on the unlinked inode: no transactions after WAL replacement")
	}
}
