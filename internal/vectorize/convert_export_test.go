package vectorize

import (
	"path/filepath"
	"reflect"
	"testing"

	"cellhive/internal/cellstore"
)

func TestConvertVectorExportPreservesANN(t *testing.T) {
	for _, metric := range []string{"euclidean", "cosine"} {
		t.Run(metric, func(t *testing.T) {
			db := legacyVectorDB(t, metric, false)
			if _, err := db.ExecContext(t.Context(), `CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
				CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms > 0;
				CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
				INSERT INTO cell_meta VALUES('txid','7');
				INSERT OR IGNORE INTO meta VALUES('index_rev','');`); err != nil {
				t.Fatal(err)
			}
			wantHits := vectorHits(t, db, "vec")
			wantState := migrationVectorState(t, db, "")
			source, target := filepath.Join(t.TempDir(), "export.sqlite"), filepath.Join(t.TempDir(), "converted.sqlite")
			if _, err := db.ExecContext(t.Context(), `VACUUM INTO ?`, source); err != nil {
				t.Fatal(err)
			}
			ext := cellstore.OfflineMigrationExtension{Validate: ValidateOfflineSchema, Migrate: MigrateOfflineSchema}
			if err := cellstore.ConvertExport(t.Context(), source, target, "__vectorize__", ext); err != nil {
				t.Fatal(err)
			}
			imported, err := cellstore.OpenImportAt(t.Context(), target)
			if err != nil {
				t.Fatal(err)
			}
			defer imported.Close()
			conn, err := imported.DB.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got := vectorHits(t, conn, "_cf_vec"); !reflect.DeepEqual(got, wantHits) {
				t.Fatalf("ANN hits changed: %v -> %v", wantHits, got)
			}
			if got := migrationVectorState(t, conn, "_cf_"); !reflect.DeepEqual(got, wantState) {
				t.Fatalf("ANN state changed: %v -> %v", wantState, got)
			}
			conn.Close()
			if _, err := imported.PutTx(t.Context(), "after-import", []byte("write"), nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}
