package vectorize

import (
	"context"
	"database/sql"
	"encoding/base64"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"testing"

	"cellhive/internal/cellstore"
)

const legacySchema = `CREATE TABLE vectors(id TEXT PRIMARY KEY,rid INTEGER NOT NULL UNIQUE,ns TEXT NOT NULL DEFAULT '',metadata TEXT,raw BLOB NOT NULL,created_ms INTEGER NOT NULL,updated_ms INTEGER NOT NULL);
CREATE INDEX vectors_ns ON vectors(ns);
CREATE TABLE meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE TABLE metadata_indexes(property TEXT PRIMARY KEY,type TEXT NOT NULL,created_ms INTEGER NOT NULL);
CREATE VIRTUAL TABLE vec USING vec1(embedding, ns);`

func legacyVectorDB(t *testing.T, metric string, ann bool) *sql.Conn {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "legacy.db")+"?_journal_mode=WAL&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := c.ExecContext(context.Background(), q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(legacySchema)
	exec(`INSERT INTO meta VALUES('dimensions','8'),('metric',?),('next_rid','900'),('index_configured','1'),('last_mutation','keep-me'); INSERT INTO metadata_indexes VALUES('tag','string',12)`, metric)
	for i := 0; i < 256; i++ {
		v := make([]float32, 8)
		for j := range v {
			v[j] = float32((i*7+j*13)%1009+1) / 1009
		}
		exec(`INSERT INTO vectors VALUES(?,?,?, ?,?,11,12)`, fmt.Sprintf("v%d", i), i+20, "tenant", `{"tag":"keep"}`, encodeValues(v))
	}
	exec(`INSERT INTO vec(rowid,embedding,ns) SELECT rid,raw,ns FROM vectors`)
	exec(`INSERT INTO vec(cmd,arg) VALUES('rebuild',?)`, fmt.Sprintf(`{"index":"flat","distance":%q}`, vec1Distance(metric)))
	if ann {
		var model []byte
		if err := c.QueryRowContext(context.Background(), `SELECT vec1_train(raw,?) FROM vectors`, fmt.Sprintf(`{"distance":%q,"nbucket":16,"quantizer":"none","nthread":1}`, vec1Distance(metric))).Scan(&model); err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO vec(cmd,arg) VALUES('rebuild',?)`, model)
		exec(`INSERT INTO meta VALUES('ann_model',?),('ann_rev','rev1'),('index_rev','rev1'),('ann_buckets','16'),('ann_quantizer','none'),('ann_codesize','0'),('ann_nprobe','16')`, base64.StdEncoding.EncodeToString(model))
	}
	return c
}

func vectorHits(t *testing.T, c *sql.Conn, name string) []hit {
	t.Helper()
	v := make([]float32, 8)
	for j := range v {
		v[j] = float32((71*7+j*13)%1009+1) / 1009
	}
	rows, err := c.QueryContext(context.Background(), `SELECT rowid,distance FROM `+name+`(?, '{"K":5,"nprobe":16}') WHERE ns='tenant'`, encodeValues(v))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var hits []hit
	for rows.Next() {
		var h hit
		if err := rows.Scan(&h.rid, &h.score); err != nil {
			t.Fatal(err)
		}
		hits = append(hits, h)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return hits
}

func TestOfflineVectorMigration(t *testing.T) {
	for _, metric := range []string{"cosine", "euclidean"} {
		for _, ann := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ann=%v", metric, ann), func(t *testing.T) {
				ctx := context.Background()
				c := legacyVectorDB(t, metric, ann)
				before := vectorHits(t, c, "vec")
				var beforeData, beforeMeta, beforeModel string
				if err := c.QueryRowContext(ctx, `SELECT json_group_array(json_array(id,rid,ns,metadata,hex(raw),created_ms,updated_ms)) FROM (SELECT * FROM vectors ORDER BY rid)`).Scan(&beforeData); err != nil {
					t.Fatal(err)
				}
				if err := c.QueryRowContext(ctx, `SELECT json_group_array(json_array(k,v)) FROM (SELECT * FROM meta WHERE k NOT IN ('index_configured','index_rev') ORDER BY k)`).Scan(&beforeMeta); err != nil {
					t.Fatal(err)
				}
				if err := c.QueryRowContext(ctx, `SELECT model FROM vec1cat WHERE name='vec'`).Scan(&beforeModel); err != nil {
					t.Fatal(err)
				}
				if len(before) != 5 {
					t.Fatalf("baseline hits: %v", before)
				}
				for _, commit := range []bool{false, true} {
					if _, err := c.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
						t.Fatal(err)
					}
					if _, err := ValidateOfflineSchema(ctx, c, false); err != nil {
						t.Fatal(err)
					}
					if err := MigrateOfflineSchema(ctx, c); err != nil {
						t.Fatal(err)
					}
					if _, err := ValidateOfflineSchema(ctx, c, true); err != nil {
						t.Fatal(err)
					}
					after := vectorHits(t, c, "_cf_vec")
					var afterData, afterMeta, afterModel string
					if err := c.QueryRowContext(ctx, `SELECT json_group_array(json_array(id,rid,ns,metadata,hex(raw),created_ms,updated_ms)) FROM (SELECT * FROM _cf_vectors ORDER BY rid)`).Scan(&afterData); err != nil {
						t.Fatal(err)
					}
					if err := c.QueryRowContext(ctx, `SELECT json_group_array(json_array(k,v)) FROM (SELECT * FROM _cf_meta WHERE k NOT IN ('index_configured','index_rev') ORDER BY k)`).Scan(&afterMeta); err != nil {
						t.Fatal(err)
					}
					if err := c.QueryRowContext(ctx, `SELECT model FROM vec1cat WHERE name='_cf_vec'`).Scan(&afterModel); err != nil {
						t.Fatal(err)
					}
					if beforeData != afterData || beforeMeta != afterMeta || beforeModel != afterModel {
						t.Fatalf("authoritative data, metadata or model config changed")
					}
					for i, h := range before {
						if after[i].rid != h.rid || math.Abs(after[i].score-h.score) > 1e-6 {
							t.Fatalf("query changed: %v -> %v", before, after)
						}
					}
					var n int
					if err := c.QueryRowContext(ctx, `SELECT count(*) FROM _cf_vectors WHERE rid>=20 AND ns='tenant' AND metadata='{"tag":"keep"}' AND length(raw)=32 AND created_ms=11 AND updated_ms=12`).Scan(&n); err != nil || n != 256 {
						t.Fatalf("rows %d: %v", n, err)
					}
					var next, mutation, property string
					if err := c.QueryRowContext(ctx, `SELECT (SELECT v FROM _cf_meta WHERE k='next_rid'),(SELECT v FROM _cf_meta WHERE k='last_mutation'),(SELECT property FROM _cf_metadata_indexes WHERE created_ms=12)`).Scan(&next, &mutation, &property); err != nil || next != "900" || mutation != "keep-me" || property != "tag" {
						t.Fatalf("metadata %q %q %q: %v", next, mutation, property, err)
					}
					finish := "ROLLBACK"
					if commit {
						finish = "COMMIT"
					}
					if _, err := c.ExecContext(ctx, finish); err != nil {
						t.Fatal(err)
					}
					if !commit && !reflect.DeepEqual(before, vectorHits(t, c, "vec")) {
						t.Fatal("rollback changed original index")
					}
				}
			})
		}
	}
}

func TestOfflineVectorRejectsCollision(t *testing.T) {
	c := legacyVectorDB(t, "euclidean", false)
	ctx := context.Background()
	if _, err := c.ExecContext(ctx, `CREATE TABLE _CF_VEC_BASE(x)`); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateOfflineSchema(ctx, c, false); err == nil {
		t.Fatal("accepted mixed schema")
	}
}

func TestOfflineVectorRejectsModelDistanceMismatch(t *testing.T) {
	c := legacyVectorDB(t, "euclidean", true)
	ctx := context.Background()
	if _, err := c.ExecContext(ctx, `UPDATE meta SET v='cosine' WHERE k='metric'; BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	if err := MigrateOfflineSchema(ctx, c); err == nil {
		t.Fatal("accepted ANN model with wrong metric")
	}
	if _, err := c.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if len(vectorHits(t, c, "vec")) != 5 {
		t.Fatal("lost original index")
	}
}

func TestOfflineVectorRequiresTransaction(t *testing.T) {
	c := legacyVectorDB(t, "euclidean", false)
	if err := MigrateOfflineSchema(context.Background(), c); err == nil {
		t.Fatal("accepted autocommit")
	}
}

func TestOfflineVectorUnconfiguredEmpty(t *testing.T) {
	c := legacyVectorDB(t, "euclidean", false)
	ctx := context.Background()
	if _, err := c.ExecContext(ctx, `DELETE FROM vectors;DELETE FROM meta;DROP TABLE vec;CREATE VIRTUAL TABLE vec USING vec1(embedding,ns);BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	if err := MigrateOfflineSchema(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := c.QueryRowContext(ctx, `SELECT count(*) FROM _cf_meta`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("configured empty index during migration: %d %v", n, err)
	}
}

func TestOfflineVectorRejectsMalformedSchema(t *testing.T) {
	for _, ddl := range []string{
		`DROP INDEX vectors_ns;CREATE INDEX vectors_ns ON vectors(id)`,
		`ALTER TABLE vectors ADD COLUMN surprise TEXT`,
		`CREATE TRIGGER vectors AFTER INSERT ON vectors BEGIN SELECT 1; END`,
		`DROP TABLE metadata_indexes;CREATE TABLE metadata_indexes(property TEXT PRIMARY KEY,type TEXT "NOT" "NULL",created_ms INTEGER NOT NULL)`,
		`DROP TABLE metadata_indexes;CREATE TABLE metadata_indexes(property TEXT PRIMARY KEY,type TEXTNOT NULL,created_ms INTEGER NOT NULL)`,
	} {
		t.Run(ddl, func(t *testing.T) {
			c := legacyVectorDB(t, "euclidean", false)
			if _, err := c.ExecContext(context.Background(), ddl); err != nil {
				t.Fatal(err)
			}
			if _, err := ValidateOfflineSchema(context.Background(), c, false); err == nil {
				t.Fatal("accepted malformed schema")
			}
		})
	}
}

func TestRuntimeDoesNotMigrateLegacyVectorSchema(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	c, err := s.cs.Cell(ctx, Scope("acme", "legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DB.ExecContext(ctx, legacySchema); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetByIds(ctx, "acme", "legacy", []string{"a"}); err == nil {
		t.Fatal("runtime accepted legacy schema")
	}
	var n int
	if err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE name='_cf_vectors'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("runtime created parallel schema: %d %v", n, err)
	}
}

func TestRuntimeVectorPrefix(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	if _, err := s.Upsert(ctx, "acme", "prefix", Config{Dimensions: 2, Metric: "euclidean"}, []Vector{{ID: "a", Values: []float32{1, 2}}}, false); err != nil {
		t.Fatal(err)
	}
	c, err := s.cs.Cell(ctx, Scope("acme", "prefix"))
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := c.DB.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE name IN ('_cf_vectors','_cf_meta','_cf_metadata_indexes','_cf_vec','_cf_vectors_ns')`).Scan(&n); err != nil || n != 5 {
		t.Fatalf("prefixed objects=%d: %v", n, err)
	}
}

func TestOfflineVectorCoreReceipt(t *testing.T) {
	ctx := context.Background()
	c := legacyVectorDB(t, "euclidean", true)
	if _, err := c.ExecContext(ctx, `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms > 0;
CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
INSERT INTO cell_meta VALUES('txid','7');`); err != nil {
		t.Fatal(err)
	}
	ext := cellstore.OfflineMigrationExtension{Validate: ValidateOfflineSchema, Migrate: MigrateOfflineSchema}
	if receipt, err := cellstore.ValidateOfflineSchema(ctx, c, "__vectorize__", 7, ext); err != nil || receipt.TXID != 0 {
		t.Fatalf("preflight %+v: %v", receipt, err)
	}
	receipt, err := cellstore.MigrateOfflineSchema(ctx, c, "__vectorize__", 7, ext)
	if err != nil || receipt.TXID != 8 {
		t.Fatalf("migrate %+v: %v", receipt, err)
	}
	if retry, err := cellstore.MigrateOfflineSchema(ctx, c, "__vectorize__", 7, ext); err != nil || retry != receipt {
		t.Fatalf("retry %+v: %v", retry, err)
	}
	if checked, err := cellstore.ValidateOfflineSchema(ctx, c, "__vectorize__", 7, ext); err != nil || checked != receipt {
		t.Fatalf("validate %+v: %v", checked, err)
	}
	if len(vectorHits(t, c, "_cf_vec")) != 5 {
		t.Fatal("missing migrated ANN hits")
	}
	var path string
	if err := c.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	reopened, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if checked, err := cellstore.ValidateOfflineSchema(ctx, reopened, "__vectorize__", 7, ext); err != nil || checked != receipt {
		t.Fatalf("reopened validation %+v: %v", checked, err)
	}
	if !reflect.DeepEqual(vectorHits(t, c, "_cf_vec"), vectorHits(t, reopened, "_cf_vec")) {
		t.Fatal("reopened ANN results differ")
	}
}

func TestOfflineVectorPreflightRejectsBadData(t *testing.T) {
	for _, statement := range []string{
		`UPDATE meta SET v='0' WHERE k='dimensions'`,
		`UPDATE meta SET v='1' WHERE k='next_rid'`,
		`UPDATE vectors SET raw=x'0000' WHERE rid=20`,
		`UPDATE meta SET v='not-base64' WHERE k='ann_model'`,
		`UPDATE meta SET v='AAAA' WHERE k='ann_model'`,
		`UPDATE meta SET v='4' WHERE k='dimensions'; UPDATE vectors SET raw=substr(raw,1,16)`,
		`UPDATE meta SET v='cosine' WHERE k='metric'`,
	} {
		t.Run(statement, func(t *testing.T) {
			c := legacyVectorDB(t, "euclidean", true)
			ctx := context.Background()
			if _, err := c.ExecContext(ctx, statement+`; PRAGMA query_only=ON`); err != nil {
				t.Fatal(err)
			}
			if _, err := ValidateOfflineSchema(ctx, c, false); err == nil {
				t.Fatal("preflight accepted bad data")
			}
		})
	}
}
