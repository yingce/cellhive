package cellstore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"
)

const workflowRetryColumn = "retry_at_ms INTEGER NOT NULL DEFAULT 0,"

type offlineServiceObject struct {
	kind, name, parent, definition string
}

// This catalog intentionally supports complete service schemas only. Earlier
// unfinished service upgrades require a separate, explicitly reviewed converter.
func offlineServiceObjects(class string, migrated bool) []offlineServiceObject {
	if class != "__kv__" && class != "__queue__" && class != "__cron__" && class != "__timer__" && class != "__workflow__" {
		return nil
	}
	prefix := ""
	if migrated {
		prefix = "_cf_"
	}
	var objects []offlineServiceObject
	table := func(name, body string) {
		name = prefix + name
		objects = append(objects, offlineServiceObject{"table", name, name, "CREATE TABLE " + name + "(" + body + ")"})
	}
	index := func(name, parent, body string) {
		objects = append(objects, offlineServiceObject{"index", prefix + name, prefix + parent, "CREATE INDEX " + prefix + name + " ON " + prefix + parent + body})
	}
	kind, watched := "timer", []string{"timers", "timer_retry"}
	if class == "__queue__" {
		kind, watched = "queue", []string{"messages"}
		table("messages", `id TEXT PRIMARY KEY,body BLOB NOT NULL,content_type TEXT NOT NULL,visible_at_ms INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,lease_until_ms INTEGER NOT NULL DEFAULT 0,idempotency_key TEXT,idempotency_fingerprint TEXT,metadata TEXT,producer_request_id TEXT NOT NULL DEFAULT '',producer_traceparent TEXT NOT NULL DEFAULT '',source_queue TEXT NOT NULL DEFAULT '',source_generation TEXT NOT NULL DEFAULT '',source_id TEXT NOT NULL DEFAULT '',source_attempts INTEGER NOT NULL DEFAULT 0,source_created_ms INTEGER NOT NULL DEFAULT 0,created_ms INTEGER NOT NULL`)
		table("idempotency", `key TEXT PRIMARY KEY,message_id TEXT NOT NULL,fingerprint TEXT NOT NULL,expires_ms INTEGER NOT NULL`)
		table("queue_meta", `key TEXT PRIMARY KEY`)
		index("messages_claim", "messages", "(visible_at_ms,id)")
		index("messages_available", "messages", "(MAX(visible_at_ms,lease_until_ms),id)")
		index("messages_source", "messages", "(source_queue)")
		index("messages_idem", "messages", "(idempotency_key)")
		index("idempotency_expiry", "idempotency", "(expires_ms)")
	} else {
		table("timers", `token TEXT PRIMARY KEY,due_ms INTEGER NOT NULL,kind TEXT NOT NULL,scope TEXT NOT NULL,occurrence TEXT NOT NULL`)
		table("timer_retry", `token TEXT PRIMARY KEY,attempt INTEGER NOT NULL,retry_after_ms INTEGER NOT NULL`)
		table("fired", `token TEXT PRIMARY KEY,expires_ms INTEGER NOT NULL`)
		index("timers_due", "timers", "(due_ms)")
		index("timers_kind_occurrence", "timers", "(kind,occurrence)")
		index("timers_due_token", "timers", "(due_ms,token)")
		index("fired_expires", "fired", "(expires_ms)")
	}
	if class == "__workflow__" {
		table("instances", `id TEXT PRIMARY KEY,params BLOB,status TEXT NOT NULL,output BLOB,error TEXT NOT NULL DEFAULT '',created_ms INTEGER NOT NULL,updated_ms INTEGER NOT NULL,run_token TEXT NOT NULL DEFAULT '',lease_until_ms INTEGER NOT NULL DEFAULT 0,generation INTEGER NOT NULL DEFAULT 0,target_worker TEXT NOT NULL DEFAULT '',target_bundle TEXT NOT NULL DEFAULT '',target_version INTEGER NOT NULL DEFAULT 0,target_class TEXT NOT NULL DEFAULT ''`)
		table("steps", `instance_id TEXT NOT NULL,name TEXT NOT NULL,result BLOB,PRIMARY KEY(instance_id,name)`)
		table("events", `id INTEGER PRIMARY KEY AUTOINCREMENT,instance_id TEXT NOT NULL,payload BLOB,created_ms INTEGER NOT NULL,consumed INTEGER NOT NULL DEFAULT 0`)
		retryColumn := ""
		if migrated {
			retryColumn = workflowRetryColumn
		}
		table("step_attempts", `instance_id TEXT NOT NULL,name TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '',`+retryColumn+`PRIMARY KEY(instance_id,name)`)
		table("waits", `instance_id TEXT NOT NULL,name TEXT NOT NULL,deadline_ms INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(instance_id,name)`)
		index("instances_retention", "instances", "(status,updated_ms)")
		index("events_instance", "events", "(instance_id,id)")
	}
	table("schedule_outbox", `kind TEXT PRIMARY KEY,revision INTEGER NOT NULL,acknowledged INTEGER NOT NULL`)
	for _, parent := range watched {
		for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
			name := prefix + "schedule_outbox_" + parent + "_" + op
			definition := fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s BEGIN UPDATE %sschedule_outbox SET revision=revision+1 WHERE kind='%s'; END", name, op, prefix+parent, prefix, kind)
			objects = append(objects, offlineServiceObject{"trigger", name, prefix + parent, definition})
		}
	}
	return objects
}

// KV installs the timer store lazily. Any catalog member in either namespace
// identifies an initialized (or partial) store, which must validate in full.
func offlineHasServiceSchema(objects map[string]offlineSchemaObject, class string) bool {
	if class != "__kv__" {
		return class == "__queue__" || class == "__cron__" || class == "__timer__" || class == "__workflow__"
	}
	for _, obj := range offlineServiceObjects(class, false) {
		name := asciiLower(obj.name)
		if _, ok := objects[name]; ok {
			return true
		}
		if _, ok := objects["_cf_"+name]; ok {
			return true
		}
	}
	return false
}

// Some historical queue cells also opened the shared timer store. The two
// trigger families share one outbox table but have independent counters.
func serviceCatalog(class string, migrated, hasTimers bool) []offlineServiceObject {
	defs := offlineServiceObjects(class, migrated)
	prefix := ""
	if migrated {
		prefix = "_cf_"
	}
	if class == "__queue__" && hasTimers {
		for _, d := range offlineServiceObjects("__timer__", migrated) {
			if d.name != prefix+"schedule_outbox" {
				defs = append(defs, d)
			}
		}
	}
	return defs
}

// completeLegacyExport runs inside the private export transaction. Validate the
// projected complete schema before executing any SQL against the old tables.
func completeLegacyExport(ctx context.Context, conn *sql.Conn, class string, objects map[string]offlineSchemaObject) (string, error) {
	if class == "__workflow__" {
		lazy := true
		for _, name := range []string{"instances", "steps", "events", "waits", "step_attempts", "instances_retention", "events_instance"} {
			if _, ok := objects[name]; ok {
				lazy = false
			}
		}
		if lazy {
			class = "__timer__"
		}
	}
	projected := make(map[string]offlineSchemaObject, len(objects))
	for k, v := range objects {
		projected[k] = v
	}
	var ddl []string
	var kinds []string
	_, hasTimers := objects["timers"]
	for _, d := range serviceCatalog(class, false, hasTimers) {
		name := asciiLower(d.name)
		if _, ok := objects[name]; ok {
			continue
		}
		switch {
		case name == "timers_kind_occurrence" || name == "timers_due_token" || name == "messages_available" || name == "messages_claim":
		case name == "schedule_outbox":
		case d.kind == "trigger":
			kind := "timer"
			if d.parent == "messages" {
				kind = "queue"
			}
			// A partially installed trigger family is corruption. Only install an
			// entire absent family, with no acknowledged revision for that kind.
			for _, existing := range objects {
				if existing.kind == "trigger" && strings.HasPrefix(asciiLower(existing.name), "schedule_outbox_") && ((existing.parent == "messages") == (kind == "queue")) {
					return class, fmt.Errorf("cellstore: partial %s outbox", kind)
				}
			}
			if !slices.Contains(kinds, kind) {
				kinds = append(kinds, kind)
			}
		default:
			continue
		}
		projected[name] = offlineSchemaObject{d.kind, d.name, d.parent, d.definition}
		ddl = append(ddl, d.definition)
	}
	if err := offlineValidateSchema(projected, class, false); err != nil {
		return class, err
	}
	for _, stmt := range ddl {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return class, err
		}
	}
	for _, kind := range kinds {
		if _, err := conn.ExecContext(ctx, "INSERT INTO schedule_outbox(kind,revision,acknowledged) VALUES(?,1,0)", kind); err != nil {
			return class, err
		}
	}
	return class, nil
}

// Core merges owned/allowed into its global dependency and collision checks.
// No writes occur here; migrated=true validates the idempotent receipt path too.
func offlineValidateServiceSchema(objects map[string]offlineSchemaObject, class string, migrated bool) (owned, allowed map[string]bool, err error) {
	owned, allowed = map[string]bool{}, map[string]bool{}
	if !offlineHasServiceSchema(objects, class) {
		return owned, allowed, nil
	}
	timers := "timers"
	if migrated {
		timers = "_cf_timers"
	}
	_, hasTimers := objects[timers]
	definitions := serviceCatalog(class, migrated, hasTimers)
	for _, definition := range definitions {
		name := asciiLower(definition.name)
		allowed[name] = true
		if definition.kind == "table" {
			owned[name] = true
		}
	}
	for _, definition := range definitions {
		name := asciiLower(definition.name)
		object, ok := objects[name]
		// An already converted database may have a receipt from before durable
		// backoff was introduced. Its first workflow open adds the column.
		if migrated && name == "_cf_step_attempts" {
			previous := strings.Replace(definition.definition, workflowRetryColumn, "", 1)
			if offlineServiceShape(object.sql, allowed, true) == offlineServiceShape(previous, allowed, true) {
				definition.definition = previous
			}
		}
		if !ok || object.kind != definition.kind || asciiLower(object.parent) != asciiLower(definition.parent) || offlineServiceShape(object.sql, allowed, definition.kind == "table") != offlineServiceShape(definition.definition, allowed, definition.kind == "table") {
			return nil, nil, fmt.Errorf("cellstore: unsupported service schema object %q", name)
		}
		if migrated {
			if _, ok := objects[strings.TrimPrefix(name, "_cf_")]; ok {
				return nil, nil, fmt.Errorf("cellstore: legacy service object beside %q", name)
			}
		}
	}
	// Historical messages_visible is redundant with the current claim indexes.
	// Only its known shape may be removed, never an arbitrary same-name object.
	if class == "__queue__" && !migrated {
		if object, ok := objects["messages_visible"]; ok {
			if object.kind != "index" || asciiLower(object.parent) != "messages" || offlineServiceShape(object.sql, allowed, false) != offlineServiceShape("CREATE INDEX messages_visible ON messages(visible_at_ms)", allowed, false) {
				return nil, nil, fmt.Errorf("cellstore: unsupported obsolete messages_visible index")
			}
			allowed["messages_visible"] = true
		}
	}
	return owned, allowed, nil
}

// The caller owns the transaction and has already validated the entire schema.
// Dropping triggers before any DDL keeps outbox counters exactly unchanged.
func offlineMigrateServiceSchema(ctx context.Context, conn *sql.Conn, class string, objects map[string]offlineSchemaObject) error {
	_, hasTimers := objects["timers"]
	old := serviceCatalog(class, false, hasTimers)
	newObjects := serviceCatalog(class, true, hasTimers)
	for _, object := range old {
		if object.kind == "table" {
			continue
		}
		if _, err := conn.ExecContext(ctx, "DROP "+strings.ToUpper(object.kind)+` "`+object.name+`"`); err != nil {
			return err
		}
	}
	if class == "__queue__" {
		if _, err := conn.ExecContext(ctx, `DROP INDEX IF EXISTS messages_visible`); err != nil {
			return err
		}
	}
	for _, object := range old {
		if object.kind != "table" {
			continue
		}
		if _, err := conn.ExecContext(ctx, `ALTER TABLE "`+object.name+`" RENAME TO "_cf_`+object.name+`"`); err != nil {
			return err
		}
	}
	if class == "__workflow__" {
		if _, err := conn.ExecContext(ctx, `ALTER TABLE _cf_step_attempts ADD COLUMN retry_at_ms INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	for _, object := range newObjects {
		if object.kind == "table" {
			continue
		}
		if _, err := conn.ExecContext(ctx, object.definition); err != nil {
			return err
		}
	}
	return nil
}

// Preserve literal spelling and quoted keywords. Only catalog object names may
// lose double quotes (SQLite adds those during ALTER TABLE). Sorting complete
// column clauses accepts historical ADD COLUMN order without losing constraints.
func offlineServiceShape(text string, names map[string]bool, table bool) string {
	var tokens []string
	for i := 0; i < len(text); {
		c := text[i]
		if strings.ContainsRune(" \t\r\n", rune(c)) {
			i++
			continue
		}
		start := i
		if c == '\'' || c == '"' || c == '`' || c == '[' {
			end := c
			if c == '[' {
				end = ']'
			}
			i++
			for i < len(text) {
				if text[i] == end {
					i++
					if i < len(text) && text[i] == end {
						i++
						continue
					}
					break
				}
				i++
			}
			token := text[start:i]
			if c == '"' && len(token) > 1 && names[asciiLower(token[1:len(token)-1])] {
				token = asciiLower(token[1 : len(token)-1])
			}
			tokens = append(tokens, token)
			continue
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (c >= '0' && c <= '9') {
			i++
			for i < len(text) {
				c = text[i]
				if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (c >= '0' && c <= '9')) {
					break
				}
				i++
			}
			tokens = append(tokens, asciiLower(text[start:i]))
		} else {
			tokens = append(tokens, text[i:i+1])
			i++
		}
	}
	if len(tokens) > 5 && tokens[2] == "if" && tokens[3] == "not" && tokens[4] == "exists" {
		tokens = append(tokens[:2], tokens[5:]...)
	}
	if len(tokens) > 0 && tokens[len(tokens)-1] == ";" {
		tokens = tokens[:len(tokens)-1]
	}
	if table && len(tokens) > 4 && tokens[3] == "(" && tokens[len(tokens)-1] == ")" {
		var clauses []string
		depth, start := 0, 4
		for i := 4; i < len(tokens)-1; i++ {
			switch tokens[i] {
			case "(":
				depth++
			case ")":
				depth--
			case ",":
				if depth == 0 {
					clauses = append(clauses, strings.Join(tokens[start:i], " "))
					start = i + 1
				}
			}
		}
		clauses = append(clauses, strings.Join(tokens[start:len(tokens)-1], " "))
		sort.Strings(clauses)
		return strings.Join(tokens[:4], " ") + strings.Join(clauses, " , ") + ")"
	}
	return strings.Join(tokens, " ")
}
