package vectorize

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"sort"
	"testing"

	"cellhive/internal/cellstore"
	"cellhive/internal/ltx"
	"cellhive/internal/restore"
	"cellhive/internal/wal"
)

// This deliberately starts with the old format. The second LTX segment contains
// only the actual migration WAL transaction, never a post-migration snapshot.
func TestOfflineVectorMigrationDeltaRestore(t *testing.T) {
	for _, metric := range []string{"euclidean", "cosine"} {
		for _, quantizer := range []string{"flat", "none", "pq", "opq"} {
			t.Run(metric+"/"+quantizer, func(t *testing.T) {
				ctx := context.Background()
				legacy := legacyVectorDB(t, metric, quantizer == "none")
				vectorCount := 256
				if quantizer == "pq" || quantizer == "opq" {
					// Avoid the rank-deficient linear fixture for OPQ rotation.
					// Native PQ/OPQ training requires at least 512 vectors.
					vectorCount = 512
					rng := rand.New(rand.NewSource(42))
					for i := 0; i < vectorCount; i++ {
						values := make([]float32, 8)
						for j := range values {
							values[j] = rng.Float32()*2 - 1
						}
						if _, err := legacy.ExecContext(ctx, `INSERT INTO vectors(id,rid,ns,metadata,raw,created_ms,updated_ms) VALUES(?,?,'tenant','{"tag":"keep"}',?,11,12) ON CONFLICT(id) DO UPDATE SET raw=excluded.raw`, fmt.Sprintf("v%d", i), i+20, encodeValues(values)); err != nil {
							t.Fatal(err)
						}
					}
					var model []byte
					if err := legacy.QueryRowContext(ctx, `SELECT vec1_train(raw,?) FROM vectors`, fmt.Sprintf(`{"distance":%q,"nbucket":16,"quantizer":%q,"codesize":2,"nthread":1}`, vec1Distance(metric), quantizer)).Scan(&model); err != nil {
						t.Fatal(err)
					}
					if len(model) == 0 {
						t.Fatal("native training returned empty model")
					}
					if _, err := legacy.ExecContext(ctx, `DELETE FROM vec; INSERT INTO vec(rowid,embedding,ns) SELECT rid,raw,ns FROM vectors; INSERT INTO vec(cmd,arg) VALUES('rebuild',?)`, model); err != nil {
						t.Fatal(err)
					}
					if _, err := legacy.ExecContext(ctx, `INSERT INTO meta VALUES('ann_model',?),('ann_rev','quantized1'),('index_rev','quantized1'),('ann_buckets','16'),('ann_quantizer',?),('ann_codesize','2'),('ann_nprobe','16')`, base64.StdEncoding.EncodeToString(model), quantizer); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := legacy.ExecContext(ctx, `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms > 0;
CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
INSERT INTO cell_meta VALUES('txid','7');
INSERT OR IGNORE INTO meta VALUES('index_rev','');`); err != nil {
					t.Fatal(err)
				}
				wantHits := vectorHits(t, legacy, "vec")
				if len(wantHits) != 5 {
					t.Fatalf("legacy hits: %v", wantHits)
				}
				wantState := migrationVectorState(t, legacy, "")
				if quantizer == "pq" || quantizer == "opq" {
					var nativeModel struct {
						Index    string `json:"index"`
						CodeSize int    `json:"codesize"`
						Buckets  int    `json:"nbucket"`
						OPQ      bool   `json:"opq"`
					}
					if err := json.Unmarshal([]byte(wantState[3]), &nativeModel); err != nil {
						t.Fatal(err)
					}
					if nativeModel.Index != "ivfpq" || nativeModel.CodeSize != 2 || nativeModel.Buckets != 16 || nativeModel.OPQ != (quantizer == "opq") {
						t.Fatalf("unexpected native %s model: %s", quantizer, wantState[3])
					}
				}
				var source string
				if err := legacy.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&source); err != nil {
					t.Fatal(err)
				}
				if err := legacy.Close(); err != nil {
					t.Fatal(err)
				}
				scope := Scope("acme", "migrated")
				c, err := cellstore.OpenMaintenanceAt(ctx, scope, source)
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				baseline, pageSize, commit, pages, err := c.SnapshotConsistent(ctx)
				if err != nil || baseline != 7 {
					t.Fatalf("baseline %d: %v", baseline, err)
				}
				ordered := make([]ltx.WALPage, 0, len(pages))
				for pg := uint32(1); pg <= commit; pg++ {
					ordered = append(ordered, ltx.WALPage{PageNo: pg, Data: pages[pg]})
				}
				base, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: pageSize, Commit: commit, MinTXID: 1, MaxTXID: baseline}, ordered)
				if err != nil {
					t.Fatal(err)
				}
				if err := c.CheckpointTruncate(ctx); err != nil {
					t.Fatal(err)
				}
				if err := c.AcquireReadLock(ctx); err != nil {
					t.Fatal(err)
				}
				ext := cellstore.OfflineMigrationExtension{Validate: ValidateOfflineSchema, Migrate: MigrateOfflineSchema}
				receipt, err := c.MigrateOffline(ctx, baseline, ext)
				if err != nil || receipt.TXID != 8 {
					t.Fatalf("migration %+v: %v", receipt, err)
				}
				cursor := wal.NewCursor()
				defer cursor.Close()
				polled, err := cursor.Poll(c.WALPath())
				if err != nil {
					t.Fatal(err)
				}
				if len(polled.Transactions) != 1 {
					t.Fatalf("migration WAL transactions=%d, want exactly one", len(polled.Transactions))
				}
				tx := polled.Transactions[0]
				latest := map[uint32][]byte{}
				for _, frame := range tx.Frames {
					latest[frame.PageNo] = append([]byte(nil), frame.Data...)
				}
				deltaPages := make([]ltx.WALPage, 0, len(latest))
				for pg, data := range latest {
					deltaPages = append(deltaPages, ltx.WALPage{PageNo: pg, Data: data})
				}
				sort.Slice(deltaPages, func(i, j int) bool { return deltaPages[i].PageNo < deltaPages[j].PageNo })
				if len(deltaPages) == 0 || tx.DBSize == 0 {
					t.Fatal("migration produced no committed WAL pages")
				}
				delta, err := ltx.EncodeNativePages(ltx.NativeHeader{PageSize: pageSize, Commit: tx.DBSize, MinTXID: 8, MaxTXID: 8}, deltaPages)
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}

				// Negative control: the old snapshot alone must retain the old
				// schema and cannot supply the migration receipt or new vec1 table.
				oldPath := filepath.Join(t.TempDir(), "baseline.db")
				if _, err := restore.ApplyFile(oldPath, [][]byte{base}); err != nil {
					t.Fatal(err)
				}
				old, err := cellstore.OpenMaintenanceAt(ctx, scope, oldPath)
				if err != nil {
					t.Fatal(err)
				}
				defer old.Close()
				if r, err := old.ValidateOffline(ctx, baseline, ext); err != nil || r.TXID != 0 {
					t.Fatalf("baseline-only receipt %+v: %v", r, err)
				}
				var newObjects int
				if err := old.DB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE name='_cf_vec'`).Scan(&newObjects); err != nil || newObjects != 0 {
					t.Fatalf("baseline already migrated: %d %v", newObjects, err)
				}

				root := t.TempDir()
				dest := filepath.Join(root, "cells", "acme", "__vectorize__", "migrated.db")
				// No txid finalizer: receipt and B+1 must come from captured pages.
				if _, err := restore.ApplyFile(dest, [][]byte{base, delta}); err != nil {
					t.Fatal(err)
				}
				restored, err := cellstore.OpenMaintenanceAt(ctx, scope, dest)
				if err != nil {
					t.Fatal(err)
				}
				defer restored.Close()
				if got, err := restored.ValidateOffline(ctx, baseline, ext); err != nil || got != receipt {
					t.Fatalf("restored receipt %+v: %v", got, err)
				}
				rconn, err := restored.DB.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				gotHits := vectorHits(t, rconn, "_cf_vec")
				gotState := migrationVectorState(t, rconn, "_cf_")
				if err := rconn.Close(); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(wantHits, gotHits) {
					t.Fatalf("restored native hits differ: %v -> %v", wantHits, gotHits)
				}
				if !reflect.DeepEqual(wantState, gotState) {
					t.Fatal("restored vectors, metadata, catalog or native ANN configuration differ")
				}
				if err := restored.Close(); err != nil {
					t.Fatal(err)
				}
				// Finally exercise normal runtime reads and writes on the recovered
				// file, including reuse of the preserved next_rid allocation.
				cs, err := cellstore.New(root)
				if err != nil {
					t.Fatal(err)
				}
				defer cs.Close()
				store := New(cs)
				cfg := Config{Dimensions: 8, Metric: metric}
				info, err := store.Describe(ctx, "acme", "migrated", cfg)
				if err != nil || info.VectorCount != vectorCount {
					t.Fatalf("runtime describe %+v: %v", info, err)
				}
				if quantizer != "flat" && (info.ANN == nil || info.ANN.Quantizer != quantizer || info.ANN.NProbe != 16) {
					t.Fatalf("runtime ANN metadata %+v", info.ANN)
				}
				query := make([]float32, 8)
				for j := range query {
					query[j] = float32((71*7+j*13)%1009+1) / 1009
				}
				result, err := store.Query(ctx, "acme", "migrated", cfg, Query{Vector: query, TopK: 5, Namespace: "tenant", ReturnValues: true, ReturnMetadata: "all"})
				if err != nil || len(result.Matches) != len(wantHits) {
					t.Fatalf("restored runtime query %+v: %v", result, err)
				}
				for i, match := range result.Matches {
					want := wantHits[i]
					if match.ID != fmt.Sprintf("v%d", want.rid-20) || match.Score != scoreFromDistance(metric, want.score) || match.Namespace != "tenant" || string(match.Metadata) != `{"tag":"keep"}` || len(match.Values) != 8 {
						t.Fatalf("runtime match %d changed: %+v, native %+v", i, match, want)
					}
				}
				if _, err := store.Upsert(ctx, "acme", "migrated", cfg, []Vector{{ID: "after-restore", Values: []float32{1, 2, 3, 4, 5, 6, 7, 8}}}, false); err != nil {
					t.Fatal(err)
				}
				rc, err := cs.Cell(ctx, scope)
				if err != nil {
					t.Fatal(err)
				}
				var rid int64
				if err := rc.DB.QueryRowContext(ctx, `SELECT rid FROM _cf_vectors WHERE id='after-restore'`).Scan(&rid); err != nil || rid != 900 {
					t.Fatalf("restored next_rid allocation %d: %v", rid, err)
				}
			})
		}
	}
}

func migrationVectorState(t *testing.T, c *sql.Conn, prefix string) []string {
	t.Helper()
	queries := []string{
		`SELECT json_group_array(json_array(id,rid,ns,metadata,hex(raw),created_ms,updated_ms)) FROM (SELECT * FROM ` + prefix + `vectors ORDER BY rid)`,
		`SELECT json_group_array(json_array(k,v)) FROM (SELECT * FROM ` + prefix + `meta ORDER BY k)`,
		`SELECT json_group_array(json_array(property,type,created_ms)) FROM (SELECT * FROM ` + prefix + `metadata_indexes ORDER BY property)`,
		`SELECT model FROM vec1cat WHERE database='main' AND name='` + prefix + `vec'`,
	}
	state := make([]string, len(queries))
	for i, q := range queries {
		if err := c.QueryRowContext(context.Background(), q).Scan(&state[i]); err != nil {
			t.Fatal(err)
		}
	}
	return state
}
