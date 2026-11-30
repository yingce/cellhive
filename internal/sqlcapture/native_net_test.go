package sqlcapture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/replica"
	"cellhive/internal/restore"
)

type netCommitter struct {
	rep          *replica.Manager
	bytes, files int64
}

func (c *netCommitter) Commit(ctx context.Context, sc cell.Scope, epoch uint64, raw []byte) error {
	_, _, err := c.rep.Append(ctx, sc, epoch, raw)
	if err == nil {
		c.bytes += int64(len(raw))
		c.files++
	}
	return err
}

type nativeNetResult struct {
	Native                                                          bool
	Kind                                                            string
	Workers, Group, Round, NoopEvery, Operations, Rows, Checkpoints int
	ElapsedMS, OpsPerSecond, P50MS, P95MS, P99MS, RecoveryMS        float64
	WALBytes, LTXBytes, LTXFiles                                    int64
	ContentHash                                                     string
}

// Fixed-N SQL + existing filesystem-bucket durability benchmark, NOT Worker
// throughput or a fleet network benchmark. Both real root implementations use
// FULL on the actual writer, identical SQL/authorizer/workload/checkpoint points,
// and verify restored business rows. No synthetic HEAD/receipt protocol is used.
func TestNativeNetBenchmark(t *testing.T) {
	if os.Getenv("CELLHIVE_NATIVE_NET_BENCH") != "1" {
		t.Skip("explicit fixed-work benchmark only")
	}
	for round := 1; round <= 3; round++ {
		arms := []bool{false, true}
		if round%2 == 0 {
			arms = []bool{true, false}
		}
		for _, noop := range []int{0, 8} {
			for _, kind := range []string{"KV", "D1SQL"} {
				for _, workers := range []int{1, 4} {
					for _, group := range []int{1, 16} {
						for _, native := range arms {
							r := runNativeNet(t, native, kind, workers, group, round, noop)
							raw, err := json.Marshal(r)
							if err != nil {
								t.Fatal(err)
							}
							fmt.Println("NATIVE_NET " + string(raw))
						}
					}
				}
			}
		}
	}
}

func runNativeNet(t *testing.T, native bool, kind string, workers, group, round, noop int) nativeNetResult {
	t.Helper()
	ctx := t.Context()
	const count = 256
	store, err := cellstore.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.NativeSchema = native
	class := "__kv__"
	if kind == "D1SQL" {
		class = "__d1__"
	}
	scope := cell.Scope{Namespace: "bench", Class: class, ID: "fixed"}
	c, err := store.Cell(ctx, scope)
	if err != nil {
		t.Fatal(err)
	}
	if kind == "D1SQL" {
		if _, err := c.DB.Exec(`CREATE TABLE business(key TEXT PRIMARY KEY,value BLOB NOT NULL); CREATE INDEX business_value ON business(value)`); err != nil {
			t.Fatal(err)
		}
	}
	b, err := bucket.NewFSBucket(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	committer := &netCommitter{rep: replica.New(b)}
	var poll func(context.Context) error
	var wait func(context.Context, cellstore.CaptureTicket) (cell.LTXPosition, error)
	var checkpoint func(context.Context) error
	if native {
		n, err := NewNative(ctx, c, scope, 1, 0, committer)
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close()
		poll, wait, checkpoint = n.Poll, n.Wait, n.Checkpoint
		if err := poll(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		baseline, err := c.TxID(ctx)
		if err != nil || baseline != 1 {
			t.Fatalf("legacy baseline=%d err=%v", baseline, err)
		}
		old, err := New(c, scope, 1, baseline, committer)
		if err != nil {
			t.Fatal(err)
		}
		defer old.cursor.Close()
		defer old.backgroundCancel()
		old.PipelineThreshold = 24 * time.Hour // both arms use one synchronous proof group
		if err := old.Snapshot(ctx); err != nil {
			t.Fatal(err)
		}
		poll, wait, checkpoint = old.poll, old.WaitTicket, old.Snapshot
	}
	// Native initialization may replace the idle connection. Configure AFTER
	// initialization, and verify again after every same-connection rotation.
	configure := `PRAGMA synchronous=FULL`
	if !native {
		configure += `; PRAGMA wal_autocheckpoint=0`
	} // setter would replace the native hook
	if _, err := c.DB.Exec(configure); err != nil {
		t.Fatal(err)
	}
	checkFull := func() {
		t.Helper()
		var value int
		if err := c.DB.QueryRow(`PRAGMA synchronous`).Scan(&value); err != nil || value != 2 {
			t.Fatalf("actual writer not FULL: %d %v", value, err)
		}
	}
	checkFull()
	committer.bytes, committer.files = 0, 0
	r := nativeNetResult{Native: native, Kind: kind, Workers: workers, Group: group, Round: round, NoopEvery: noop, Operations: count}
	starts := make([]time.Time, count)
	tickets := make([]cellstore.CaptureTicket, count)
	var latencies []float64
	var previous int64
	if info, err := os.Stat(c.WALPath()); err == nil {
		previous = info.Size()
	}
	start := time.Now()
	for first := 0; first < count; first += group {
		end := first + group
		if end > count {
			end = count
		}
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for worker := 0; worker < workers; worker++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := first + worker; i < end; i += workers {
					starts[i] = time.Now()
					_, err := c.Tx(ctx, func(tx *sql.Tx) error {
						qctx := ctx
						if kind == "D1SQL" {
							qctx = cellstore.TenantSQL(ctx)
						}
						if noop > 0 && i%noop == 0 {
							var one int
							return tx.QueryRowContext(qctx, `SELECT 1`).Scan(&one)
						}
						query := `INSERT INTO _cf_kv(key,value,updated_ms) VALUES(?,?,0)`
						if kind == "D1SQL" {
							query = `INSERT INTO business(key,value) VALUES(?,?)`
						}
						_, err := tx.ExecContext(qctx, query, fmt.Sprintf("key-%06d", i), []byte("fixed-value-0123456789abcdef"))
						return err
					})
					if err != nil {
						errs <- err
						return
					}
					tickets[i], err = c.CaptureTicket(ctx)
					if err != nil {
						errs <- err
						return
					}
				}
			}(worker)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		if info, err := os.Stat(c.WALPath()); err == nil {
			r.WALBytes += info.Size() - previous
			previous = info.Size()
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if err := poll(ctx); err != nil {
			t.Fatal(err)
		}
		for i := first; i < end; i++ {
			if _, err := wait(ctx, tickets[i]); err != nil {
				t.Fatal(err)
			}
			latencies = append(latencies, float64(time.Since(starts[i]))/float64(time.Millisecond))
		}
		if end%128 == 0 {
			if err := checkpoint(ctx); err != nil {
				t.Fatal(err)
			}
			r.Checkpoints++
			previous = 0
			checkFull()
		}
	}
	if err := poll(ctx); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	r.ElapsedMS = float64(elapsed) / float64(time.Millisecond)
	r.OpsPerSecond = count / elapsed.Seconds()
	r.LTXBytes, r.LTXFiles = committer.bytes, committer.files
	sort.Float64s(latencies)
	r.P50MS = latencies[len(latencies)*50/100]
	r.P95MS = latencies[len(latencies)*95/100]
	r.P99MS = latencies[len(latencies)*99/100]
	recoveryStart := time.Now()
	segments, err := committer.rep.RestoreChain(ctx, scope, 1)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([][]byte, len(segments))
	for i := range segments {
		raw[i] = segments[i].Raw
	}
	path := filepath.Join(t.TempDir(), "restored.db")
	if _, err := restore.ApplyFile(path, raw); err != nil {
		t.Fatal(err)
	}
	db, err := cellstore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	table := "_cf_kv"
	if kind == "D1SQL" {
		table = "business"
	}
	rows, err := db.Query(`SELECT key,value FROM ` + table + ` ORDER BY key`)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	for rows.Next() {
		var key string
		var value []byte
		if err := rows.Scan(&key, &value); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(hash, "%s:%x\n", key, value)
		r.Rows++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	want := count
	if noop > 0 {
		want -= count / noop
	}
	if r.Rows != want {
		t.Fatalf("restored rows=%d want=%d", r.Rows, want)
	}
	r.ContentHash = hex.EncodeToString(hash.Sum(nil))
	expected := sha256.New()
	for i := 0; i < count; i++ {
		if noop > 0 && i%noop == 0 {
			continue
		}
		fmt.Fprintf(expected, "key-%06d:%x\n", i, []byte("fixed-value-0123456789abcdef"))
	}
	if !bytes.Equal(hash.Sum(nil), expected.Sum(nil)) {
		t.Fatalf("restored business content hash mismatch: %s", r.ContentHash)
	}
	r.RecoveryMS = float64(time.Since(recoveryStart)) / float64(time.Millisecond)
	return r
}
