package cellstore_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"cellhive/internal/cellstore"
	"cellhive/internal/timer"
)

// Fixed legacy fixtures transcribed from ebf8e23a09fbea8592889b8806e7ecdf3ba2606a:
// cellstore/cellstore.go migrate+ensureKVExpires; queue/queue.go schema+ALTERs;
// queue/idempotency.go migrateIdempotency; timer/store.go and workflow/workflow.go
// schema; scheduleoutbox/outbox.go Install. Do not derive these from the runtime
// schema or migration catalog: both may change independently of the old format.
const legacyServiceCommon = `
CREATE TABLE kv(key TEXT PRIMARY KEY,value BLOB NOT NULL,meta BLOB,updated_ms INTEGER NOT NULL,expires_ms INTEGER NOT NULL DEFAULT 0);
CREATE INDEX kv_expires ON kv(expires_ms) WHERE expires_ms > 0;
CREATE TABLE cell_meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
INSERT INTO cell_meta VALUES('txid','41'),('created_ms','123000');
CREATE TABLE schedule_outbox(kind TEXT PRIMARY KEY,revision INTEGER NOT NULL,acknowledged INTEGER NOT NULL);
`

const legacyServiceQueueTable = `
CREATE TABLE messages (
 id TEXT PRIMARY KEY, body BLOB NOT NULL, content_type TEXT NOT NULL,
 visible_at_ms INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 lease_until_ms INTEGER NOT NULL DEFAULT 0, idempotency_key TEXT,
 idempotency_fingerprint TEXT, metadata TEXT,
 producer_request_id TEXT NOT NULL DEFAULT '', producer_traceparent TEXT NOT NULL DEFAULT '',
 source_queue TEXT NOT NULL DEFAULT '', source_generation TEXT NOT NULL DEFAULT '',
 source_id TEXT NOT NULL DEFAULT '', source_attempts INTEGER NOT NULL DEFAULT 0,
 source_created_ms INTEGER NOT NULL DEFAULT 0, created_ms INTEGER NOT NULL
);
`

// The old startup's explicit ADD COLUMN order puts created_ms before additions.
// This is an already-upgraded legacy fixture, not a test of the old upgrader.
const legacyServiceQueueUpgradedTable = `
CREATE TABLE messages(id TEXT PRIMARY KEY,body BLOB NOT NULL,content_type TEXT NOT NULL,visible_at_ms INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,lease_until_ms INTEGER NOT NULL DEFAULT 0,idempotency_key TEXT,created_ms INTEGER NOT NULL);
ALTER TABLE messages ADD COLUMN idempotency_fingerprint TEXT;
ALTER TABLE messages ADD COLUMN metadata TEXT;
ALTER TABLE messages ADD COLUMN producer_request_id TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN producer_traceparent TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN source_queue TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN source_generation TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN source_id TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN source_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE messages ADD COLUMN source_created_ms INTEGER NOT NULL DEFAULT 0;
`

const legacyServiceQueue = `
CREATE INDEX messages_claim ON messages(visible_at_ms,id);
CREATE INDEX messages_available ON messages(MAX(visible_at_ms,lease_until_ms),id);
CREATE INDEX messages_source ON messages(source_queue);
CREATE INDEX messages_idem ON messages(idempotency_key);
CREATE TABLE idempotency(key TEXT PRIMARY KEY,message_id TEXT NOT NULL,fingerprint TEXT NOT NULL,expires_ms INTEGER NOT NULL);
CREATE INDEX idempotency_expiry ON idempotency(expires_ms);
CREATE TABLE queue_meta(key TEXT PRIMARY KEY);
INSERT INTO queue_meta VALUES('idempotency-v1');
INSERT INTO schedule_outbox VALUES('queue',1,0);
CREATE TRIGGER schedule_outbox_messages_INSERT AFTER INSERT ON messages BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='queue'; END;
CREATE TRIGGER schedule_outbox_messages_UPDATE AFTER UPDATE ON messages BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='queue'; END;
CREATE TRIGGER schedule_outbox_messages_DELETE AFTER DELETE ON messages BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='queue'; END;
INSERT INTO messages(id,body,content_type,visible_at_ms,attempts,lease_until_ms,idempotency_key,idempotency_fingerprint,metadata,producer_request_id,producer_traceparent,source_queue,source_generation,source_id,source_attempts,source_created_ms,created_ms)
 VALUES('message',x'0001ff','bytes',7123,2,8123,'dedup','fixed-fingerprint','{"tag":7}','request','trace','source','generation','source-id',3,100,123);
INSERT INTO idempotency VALUES('send:dedup','message','fixed-fingerprint',86400123);
`

const legacyServiceTimer = `
CREATE TABLE timers(token TEXT PRIMARY KEY,due_ms INTEGER NOT NULL,kind TEXT NOT NULL,scope TEXT NOT NULL,occurrence TEXT NOT NULL);
CREATE INDEX timers_due ON timers(due_ms);
CREATE INDEX timers_kind_occurrence ON timers(kind,occurrence);
CREATE INDEX timers_due_token ON timers(due_ms,token);
CREATE TABLE timer_retry(token TEXT PRIMARY KEY,attempt INTEGER NOT NULL,retry_after_ms INTEGER NOT NULL);
CREATE TABLE fired(token TEXT PRIMARY KEY,expires_ms INTEGER NOT NULL);
CREATE INDEX fired_expires ON fired(expires_ms);
INSERT INTO schedule_outbox VALUES('timer',1,0);
CREATE TRIGGER schedule_outbox_timers_INSERT AFTER INSERT ON timers BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
CREATE TRIGGER schedule_outbox_timers_UPDATE AFTER UPDATE ON timers BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
CREATE TRIGGER schedule_outbox_timers_DELETE AFTER DELETE ON timers BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
CREATE TRIGGER schedule_outbox_timer_retry_INSERT AFTER INSERT ON timer_retry BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
CREATE TRIGGER schedule_outbox_timer_retry_UPDATE AFTER UPDATE ON timer_retry BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
CREATE TRIGGER schedule_outbox_timer_retry_DELETE AFTER DELETE ON timer_retry BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='timer'; END;
`

const legacyServiceCronTimerRows = `
INSERT INTO timers VALUES('retry-token',123,'cron','migration/__cron__/service','occurrence');
INSERT INTO timer_retry VALUES('retry-token',4,789);
INSERT INTO fired VALUES('old-token',987654);
`

const legacyServiceWorkflow = `
CREATE TABLE instances (
 id TEXT PRIMARY KEY, params BLOB, status TEXT NOT NULL, output BLOB,
 error TEXT NOT NULL DEFAULT '', created_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL,
 run_token TEXT NOT NULL DEFAULT '', lease_until_ms INTEGER NOT NULL DEFAULT 0,
 generation INTEGER NOT NULL DEFAULT 0, target_worker TEXT NOT NULL DEFAULT '',
 target_bundle TEXT NOT NULL DEFAULT '', target_version INTEGER NOT NULL DEFAULT 0,
 target_class TEXT NOT NULL DEFAULT ''
);
CREATE INDEX instances_retention ON instances(status,updated_ms);
CREATE TABLE steps(instance_id TEXT NOT NULL,name TEXT NOT NULL,result BLOB,PRIMARY KEY(instance_id,name));
CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT,instance_id TEXT NOT NULL,payload BLOB,created_ms INTEGER NOT NULL,consumed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE step_attempts(instance_id TEXT NOT NULL,name TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '',PRIMARY KEY(instance_id,name));
CREATE TABLE waits(instance_id TEXT NOT NULL,name TEXT NOT NULL,deadline_ms INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(instance_id,name));
CREATE INDEX events_instance ON events(instance_id,id);
INSERT INTO instances VALUES('instance',x'0001ff','running',x'ff00','retry',123,456,'run-token',789,3,'worker','bundle',7,'Workflow');
INSERT INTO steps VALUES('instance','step',x'00ff');
INSERT INTO step_attempts VALUES('instance','step',3,'retry');
INSERT INTO waits VALUES('instance','event',555);
INSERT INTO events VALUES(17,'instance',x'00ff',123,1);
INSERT INTO events VALUES(99,'instance',NULL,124,0);
DELETE FROM events WHERE id=99;
`

func serviceMigrationFixture(t *testing.T, class string) (*sql.Conn, []string, uint64) {
	t.Helper()
	return serviceMigrationFixtureSQL(t, class, legacyServiceQueueTable)
}

func serviceMigrationFixtureSQL(t *testing.T, class, queueTable string) (*sql.Conn, []string, uint64) {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open(cellstore.D1DriverName, filepath.Join(t.TempDir(), "legacy.db")+"?_journal_mode=WAL&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	serviceExec(t, conn, legacyServiceCommon)
	tables := []string{"kv", "cell_meta", "schedule_outbox"}
	switch class {
	case "__queue__":
		serviceExec(t, conn, queueTable+legacyServiceQueue)
		tables = append(tables, "messages", "idempotency", "queue_meta")
	case "__workflow__":
		serviceExec(t, conn, legacyServiceWorkflow)
		tables = append(tables, "instances", "steps", "events", "step_attempts", "waits")
	case "__cron__", "__timer__", "__kv__":
	default:
		t.Fatalf("unsupported legacy fixture class %q", class)
	}
	if class != "__queue__" {
		serviceExec(t, conn, legacyServiceTimer)
		if class == "__kv__" {
			tm := timer.New(456, timer.KindKVExpire, "migration/__kv__/service", "kv-expire")
			if _, err := conn.ExecContext(ctx, `INSERT INTO timers VALUES(?,?,?,?,?)`, tm.Token, tm.DueAtMs, tm.Kind, tm.Scope, tm.Occurrence); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.ExecContext(ctx, `INSERT INTO timer_retry VALUES(?,4,789)`, tm.Token); err != nil {
				t.Fatal(err)
			}
			serviceExec(t, conn, `INSERT INTO fired VALUES('old-token',987654); INSERT INTO kv VALUES('keep',x'01',NULL,123,0)`)
		} else {
			serviceExec(t, conn, legacyServiceCronTimerRows)
		}
		tables = append(tables, "timers", "timer_retry", "fired")
	}
	serviceExec(t, conn, `INSERT INTO kv VALUES('ttl',x'00ff',x'0102',123,456); UPDATE schedule_outbox SET revision=87,acknowledged=82;`)
	var baseline uint64
	if err := conn.QueryRowContext(ctx, `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	return conn, tables, baseline
}

type serviceExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func serviceExec(t *testing.T, db serviceExecer, text string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), text); err != nil {
		t.Fatal(err)
	}
}

func serviceRows(t *testing.T, conn *sql.Conn, table string) [][]any {
	t.Helper()
	rows, err := conn.QueryContext(context.Background(), `SELECT * FROM "`+table+`" ORDER BY rowid`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var result [][]any
	for rows.Next() {
		values, pointers := make([]any, len(cols)), make([]any, len(cols))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		result = append(result, values)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestOfflineServiceMigrationPreservesAndRetries(t *testing.T) {
	for _, class := range []string{"__queue__", "__cron__", "__timer__", "__workflow__", "__kv__"} {
		t.Run(class, func(t *testing.T) {
			conn, tables, baseline := serviceMigrationFixture(t, class)
			before := map[string][][]any{}
			for _, table := range tables {
				if table != "cell_meta" {
					before[table] = serviceRows(t, conn, table)
					if table == "step_attempts" {
						for i := range before[table] {
							before[table][i] = append(before[table][i], int64(0))
						}
					}
				}
			}
			receipt, err := cellstore.MigrateOfflineSchema(context.Background(), conn, class, baseline)
			if err != nil {
				t.Fatal(err)
			}
			if receipt.TXID != baseline+1 {
				t.Fatalf("receipt: %+v", receipt)
			}
			for table, rows := range before {
				if got := serviceRows(t, conn, "_cf_"+table); !reflect.DeepEqual(got, rows) {
					t.Fatalf("%s changed: %v -> %v", table, rows, got)
				}
			}
			var changesBefore, changesAfter int
			if err := conn.QueryRowContext(context.Background(), `SELECT total_changes()`).Scan(&changesBefore); err != nil {
				t.Fatal(err)
			}
			second, err := cellstore.MigrateOfflineSchema(context.Background(), conn, class, baseline)
			if err != nil || second != receipt {
				t.Fatalf("retry: %+v %v", second, err)
			}
			if err := conn.QueryRowContext(context.Background(), `SELECT total_changes()`).Scan(&changesAfter); err != nil {
				t.Fatal(err)
			}
			if changesBefore != changesAfter {
				t.Fatal("retry wrote rows")
			}
			if class == "__workflow__" {
				serviceExec(t, conn, `INSERT INTO _cf_events(instance_id,created_ms) VALUES('instance',125)`)
				var id int
				if err := conn.QueryRowContext(context.Background(), `SELECT max(id) FROM _cf_events`).Scan(&id); err != nil || id != 100 {
					t.Fatalf("sequence %d: %v", id, err)
				}
			}
			table, kind := "timers", "timer"
			if class == "__queue__" {
				table, kind = "messages", "queue"
				var unique int
				if err := conn.QueryRowContext(context.Background(), `SELECT "unique" FROM pragma_index_list('_cf_messages') WHERE name='_cf_messages_idem'`).Scan(&unique); err != nil || unique != 0 {
					t.Fatalf("idem index unique=%d: %v", unique, err)
				}
			}
			serviceExec(t, conn, `UPDATE _cf_`+table+` SET rowid=rowid`)
			var revision, ack int
			if err := conn.QueryRowContext(context.Background(), `SELECT revision,acknowledged FROM _cf_schedule_outbox WHERE kind=?`, kind).Scan(&revision, &ack); err != nil {
				t.Fatal(err)
			}
			if revision != 87+len(before[table]) || ack != 82 {
				t.Fatalf("broken trigger counters: %d/%d", revision, ack)
			}
			var mutations string
			increments := 3
			if class == "__queue__" {
				mutations = `INSERT INTO _cf_messages(id,body,content_type,visible_at_ms,created_ms,idempotency_key) SELECT 'same-key',body,content_type,visible_at_ms,created_ms,idempotency_key FROM _cf_messages LIMIT 1; UPDATE _cf_messages SET attempts=attempts+1 WHERE id='same-key'; DELETE FROM _cf_messages WHERE id='same-key';`
			} else {
				mutations = `INSERT INTO _cf_timers VALUES('trigger-check',1,'cron','s','o'); UPDATE _cf_timers SET due_ms=2 WHERE token='trigger-check'; DELETE FROM _cf_timers WHERE token='trigger-check'; INSERT INTO _cf_timer_retry VALUES('trigger-check',1,2); UPDATE _cf_timer_retry SET attempt=2 WHERE token='trigger-check'; DELETE FROM _cf_timer_retry WHERE token='trigger-check';`
				increments = 6
			}
			serviceExec(t, conn, mutations)
			var nextRevision int
			if err := conn.QueryRowContext(context.Background(), `SELECT revision FROM _cf_schedule_outbox WHERE kind=?`, kind).Scan(&nextRevision); err != nil || nextRevision != revision+increments {
				t.Fatalf("trigger operations revision=%d want=%d: %v", nextRevision, revision+increments, err)
			}
		})
	}
}

func TestConvertServiceExportPreservesDataAndNextWrite(t *testing.T) {
	for _, class := range []string{"__queue__", "__cron__", "__timer__", "__workflow__", "__kv__"} {
		t.Run(class, func(t *testing.T) {
			conn, tables, _ := serviceMigrationFixture(t, class)
			before := map[string][][]any{}
			for _, table := range tables {
				if table != "cell_meta" {
					before[table] = serviceRows(t, conn, table)
					if table == "step_attempts" {
						for i := range before[table] {
							before[table][i] = append(before[table][i], int64(0))
						}
					}
				}
			}
			source, target := filepath.Join(t.TempDir(), "export.sqlite"), filepath.Join(t.TempDir(), "converted.sqlite")
			if _, err := conn.ExecContext(t.Context(), `VACUUM INTO ?`, source); err != nil {
				t.Fatal(err)
			}
			if err := cellstore.ConvertExport(t.Context(), source, target, class); err != nil {
				t.Fatal(err)
			}
			imported, err := cellstore.OpenImportAt(t.Context(), target)
			if err != nil {
				t.Fatal(err)
			}
			defer imported.Close()
			read, err := imported.DB.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for table, want := range before {
				if got := serviceRows(t, read, "_cf_"+table); !reflect.DeepEqual(got, want) {
					t.Fatalf("converted %s changed: %v -> %v", table, want, got)
				}
			}
			read.Close()
			if class == "__kv__" {
				checkConvertedKVExpiry(t, imported)
				return
			}
			if _, err := imported.Tx(t.Context(), func(tx *sql.Tx) error {
				table := "_cf_timers"
				if class == "__queue__" {
					table = "_cf_messages"
				}
				_, err := tx.ExecContext(t.Context(), `UPDATE `+table+` SET rowid=rowid`)
				return err
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func checkConvertedKVExpiry(t *testing.T, imported *cellstore.Cell) {
	t.Helper()
	ctx := t.Context()
	st, err := timer.NewStore(ctx, imported)
	if err != nil {
		t.Fatal(err)
	}
	if fired, err := st.IsFired(ctx, "old-token", 789); err != nil || !fired {
		t.Fatalf("legacy fired token: %v, %v", fired, err)
	}
	if due, err := st.NextDue(ctx); err != nil || due != 789 {
		t.Fatalf("next retry: %d, %v", due, err)
	}
	if early, err := st.Due(ctx, 788, 1); err != nil || len(early) != 0 {
		t.Fatalf("premature retry: %+v, %v", early, err)
	}
	ready, err := st.Due(ctx, 789, 1)
	if err != nil || len(ready) != 1 || ready[0].Kind != timer.KindKVExpire {
		t.Fatalf("expiry dispatch: %+v, %v", ready, err)
	}
	if n, next, err := imported.DeleteExpired(ctx, 789); err != nil || n != 1 || next != 0 {
		t.Fatalf("expired KV deletion: deleted=%d next=%d err=%v", n, next, err)
	}
	if err := st.MarkFired(ctx, ready[0].Token, 12345); err != nil {
		t.Fatal(err)
	}
	if next, err := st.NextDue(ctx); err != nil || next != 0 {
		t.Fatalf("residual timer: %d, %v", next, err)
	}
	var key string
	if err := imported.DB.QueryRowContext(ctx, `SELECT key FROM _cf_kv`).Scan(&key); err != nil || key != "keep" {
		t.Fatalf("surviving key: %q, %v", key, err)
	}
}

func TestOfflineKVRejectsPartialTimerStore(t *testing.T) {
	for _, damage := range []string{
		`DROP TABLE timers`,
		`DROP TABLE fired`,
		`DROP TRIGGER schedule_outbox_timer_retry_INSERT`,
		`UPDATE schedule_outbox SET acknowledged=revision+1`,
	} {
		t.Run(damage, func(t *testing.T) {
			conn, _, baseline := serviceMigrationFixture(t, "__kv__")
			serviceExec(t, conn, damage)
			if _, err := cellstore.ValidateOfflineSchema(t.Context(), conn, "__kv__", baseline); err == nil {
				t.Fatal("validated incomplete timer store")
			}
			if _, err := cellstore.MigrateOfflineSchema(t.Context(), conn, "__kv__", baseline); err == nil {
				t.Fatal("migrated incomplete timer store")
			}
		})
	}
}

func TestOfflineServiceMigrationRejectsUnexpectedSchema(t *testing.T) {
	for _, extra := range []string{
		`CREATE TABLE _CF_MESSAGES(x)`,
		`CREATE INDEX _CF_messages_idem ON messages(body)`,
		`CREATE TRIGGER unknown AFTER INSERT ON messages BEGIN SELECT 1; END`,
		`CREATE VIEW dependent AS SELECT * FROM messages`,
		`CREATE TABLE unexpected(x)`,
		`ALTER TABLE messages ADD COLUMN unexpected TEXT`,
		`DROP TABLE queue_meta; CREATE TABLE queue_meta(key TEXT "PRIMARY" "KEY"); INSERT INTO queue_meta VALUES('idempotency-v1')`,
		`DROP INDEX messages_source; ALTER TABLE messages DROP COLUMN source_queue`,
		`DROP INDEX messages_idem; CREATE UNIQUE INDEX messages_idem ON messages(idempotency_key)`,
		`DROP TRIGGER schedule_outbox_messages_INSERT`,
		`DROP TRIGGER schedule_outbox_messages_UPDATE; CREATE TRIGGER schedule_outbox_messages_UPDATE AFTER UPDATE ON messages BEGIN UPDATE schedule_outbox SET revision=revision+2 WHERE kind='queue'; END`,
		`DROP TRIGGER schedule_outbox_messages_UPDATE; CREATE TRIGGER schedule_outbox_messages_UPDATE AFTER UPDATE ON messages BEGIN UPDATE schedule_outbox SET revision=revision+1 WHERE kind='QUEUE'; END`,
		`DELETE FROM queue_meta WHERE key='idempotency-v1'`,
		`UPDATE schedule_outbox SET acknowledged=revision+1`,
	} {
		t.Run(fmt.Sprint(extra), func(t *testing.T) {
			conn, tables, baseline := serviceMigrationFixture(t, "__queue__")
			serviceExec(t, conn, extra)
			// Marker/counter failures occur after the common metadata ALTERs.
			// Compare the whole schema and every row to prove transaction rollback.
			before := map[string][][]any{}
			for _, table := range append(tables, "sqlite_schema") {
				before[table] = serviceRows(t, conn, table)
			}
			if _, err := cellstore.MigrateOfflineSchema(context.Background(), conn, "__queue__", baseline); err == nil {
				t.Fatal("accepted unexpected schema")
			}
			for table, rows := range before {
				if got := serviceRows(t, conn, table); !reflect.DeepEqual(got, rows) {
					t.Fatalf("failed migration changed %s", table)
				}
			}
			var txid uint64
			if err := conn.QueryRowContext(context.Background(), `SELECT v FROM cell_meta WHERE k='txid'`).Scan(&txid); err != nil || txid != baseline {
				t.Fatalf("failed migration advanced txid %d: %v", txid, err)
			}
		})
	}
}

func TestOfflineServiceMigrationLegacyColumnOrder(t *testing.T) {
	ctx := context.Background()
	conn, _, baseline := serviceMigrationFixtureSQL(t, "__queue__", legacyServiceQueueUpgradedTable)
	before := serviceRows(t, conn, "messages")
	if _, err := cellstore.MigrateOfflineSchema(ctx, conn, "__queue__", baseline); err != nil {
		t.Fatal(err)
	}
	if after := serviceRows(t, conn, "_cf_messages"); !reflect.DeepEqual(before, after) {
		t.Fatalf("legacy columns changed: %v -> %v", before, after)
	}
}

func TestOfflineServiceMigrationObsoleteQueueIndex(t *testing.T) {
	conn, _, baseline := serviceMigrationFixture(t, "__queue__")
	serviceExec(t, conn, `CREATE INDEX messages_visible ON messages(visible_at_ms)`)
	if _, err := cellstore.MigrateOfflineSchema(context.Background(), conn, "__queue__", baseline); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := conn.QueryRowContext(context.Background(), `SELECT count(*) FROM sqlite_schema WHERE name IN ('messages_visible','_cf_messages_visible')`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("obsolete index survived: %d %v", count, err)
	}
}

func TestWorkflowMigrationReceiptBeforeRetryDeadline(t *testing.T) {
	conn, _, baseline := serviceMigrationFixture(t, "__workflow__")
	first, err := cellstore.MigrateOfflineSchema(t.Context(), conn, "__workflow__", baseline)
	if err != nil {
		t.Fatal(err)
	}
	serviceExec(t, conn, `ALTER TABLE _cf_step_attempts DROP COLUMN retry_at_ms`)
	second, err := cellstore.MigrateOfflineSchema(t.Context(), conn, "__workflow__", baseline)
	if err != nil || second != first {
		t.Fatalf("previous workflow receipt: %+v %v", second, err)
	}
}

func TestConvertExportHistoricalQueueAndTimer(t *testing.T) {
	ctx := t.Context()
	conn, _, _ := serviceMigrationFixture(t, "__queue__")
	serviceExec(t, conn, strings.Split(legacyServiceTimer, "INSERT INTO schedule_outbox")[0]+legacyServiceCronTimerRows)
	serviceExec(t, conn, "DROP INDEX messages_available; DROP INDEX timers_due_token")
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "old.db"), filepath.Join(dir, "new.db")
	if _, err := conn.ExecContext(ctx, "VACUUM INTO ?", src); err != nil {
		t.Fatal(err)
	}
	if err := cellstore.ConvertExport(ctx, src, dst, "__queue__"); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(cellstore.D1DriverName, dst)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, name := range []string{"messages", "timers", "timer_retry", "fired", "idempotency", "queue_meta", "kv"} {
		if !reflect.DeepEqual(serviceRows(t, conn, name), serviceRows(t, c, "_cf_"+name)) {
			t.Errorf("rows differ in %s", name)
		}
	}
	serviceExec(t, c, "UPDATE _cf_timers SET due_ms=125; UPDATE _cf_messages SET attempts=3")
	for kind, expected := range map[string][2]int{"timer": {2, 0}, "queue": {88, 82}} {
		var got [2]int
		if err := c.QueryRowContext(ctx, "SELECT revision,acknowledged FROM _cf_schedule_outbox WHERE kind=?", kind).Scan(&got[0], &got[1]); err != nil || got != expected {
			t.Fatalf("%s got %v, want %v: %v", kind, got, expected, err)
		}
	}
	serviceExec(t, conn, "DROP TRIGGER schedule_outbox_messages_UPDATE")
	bad := filepath.Join(dir, "partial.db")
	if _, err := conn.ExecContext(ctx, "VACUUM INTO ?", bad); err != nil {
		t.Fatal(err)
	}
	if err := cellstore.ConvertExport(ctx, bad, filepath.Join(dir, "invalid.db"), "__queue__"); err == nil {
		t.Fatal("accepted partial queue triggers")
	}
}
