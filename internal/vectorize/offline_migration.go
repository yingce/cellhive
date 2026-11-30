package vectorize

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// ValidateOfflineSchema validates Vectorize's current, complete ADR-159 schema
// and returns its owned objects, including vec1 shadows. The maintenance core
// must validate common tables and reject other objects/dependencies separately.
// It performs no writes and supports both preflight and committed-receipt retry.
func ValidateOfflineSchema(ctx context.Context, conn *sql.Conn, migrated bool) ([]string, error) {
	prefix := ""
	if migrated {
		prefix = "_cf_"
	}
	definitions := map[string]string{
		"vectors":          `CREATE TABLE vectors(id TEXT PRIMARY KEY,rid INTEGER NOT NULL UNIQUE,ns TEXT NOT NULL DEFAULT '',metadata TEXT,raw BLOB NOT NULL,created_ms INTEGER NOT NULL,updated_ms INTEGER NOT NULL)`,
		"meta":             `CREATE TABLE meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)`,
		"metadata_indexes": `CREATE TABLE metadata_indexes(property TEXT PRIMARY KEY,type TEXT NOT NULL,created_ms INTEGER NOT NULL)`,
		"vectors_ns":       `CREATE INDEX vectors_ns ON ` + prefix + `vectors(ns)`,
		"vec":              `CREATE VIRTUAL TABLE vec USING vec1(embedding, ns)`,
		"vec_config":       `CREATE TABLE vec_config(id INTEGER PRIMARY KEY,val ANY)`,
		"vec_base":         `CREATE TABLE vec_base(id INTEGER PRIMARY KEY,vector BLOB,c0)`,
		"vec_idx":          `CREATE TABLE vec_idx(id INTEGER PRIMARY KEY,bucket INTEGER,first INTEGER,last INTEGER,val BLOB)`,
		"vec_idx_idx":      `CREATE INDEX vec_idx_idx ON '` + prefix + `vec_idx'(bucket,first,last)`,
		"vec_model":        `CREATE TABLE vec_model(id INTEGER PRIMARY KEY,val BLOB)`,
		"vec_meta":         `CREATE TABLE vec_meta(id INTEGER PRIMARY KEY,val BLOB)`,
	}
	rows, err := conn.QueryContext(ctx, `SELECT name,coalesce(sql,'') FROM main.sqlite_schema`)
	if err != nil {
		return nil, err
	}
	objects := map[string]string{}
	for rows.Next() {
		var name, text string
		if err := rows.Scan(&name, &text); err != nil {
			rows.Close()
			return nil, err
		}
		key := strings.ToLower(name)
		if _, exists := objects[key]; exists {
			rows.Close()
			return nil, fmt.Errorf("vectorize: ambiguous schema object %q", name)
		}
		objects[key] = text
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	owned := make([]string, 0, len(definitions))
	for old, want := range definitions {
		name := prefix + old
		opposite := "_cf_" + old
		if migrated {
			opposite = old
		}
		if _, ok := objects[opposite]; ok {
			return nil, fmt.Errorf("vectorize: conflicting schema object %q", opposite)
		}
		got, ok := objects[name]
		if !ok || vectorSchemaShape(got) == "" || vectorSchemaShape(got) != vectorSchemaShape(want) {
			return nil, fmt.Errorf("vectorize: unsupported schema object %q: %s", name, got)
		}
		owned = append(owned, name)
	}
	_, _, _, err = offlineVectorConfig(ctx, conn, prefix)
	return owned, err
}

var vectorSchemaHeader = regexp.MustCompile(`(?i)^CREATE\s+((?:VIRTUAL\s+)?(?:TABLE|INDEX))\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"[^"]+"|'[^']+'|[a-z_][a-z0-9_]*)`)
var vectorSchemaTokens = regexp.MustCompile(`[a-zA-Z_][a-zA-Z0-9_]*|[0-9]+|'(?:[^']|'')*'|"(?:[^"]|"")*"|[^\s]`)

// Only the object header is quote-insensitive; quoted constraint words in the
// body must never be mistaken for actual constraints.
func vectorSchemaShape(text string) string {
	header := vectorSchemaHeader.FindStringIndex(strings.TrimSpace(text))
	text = strings.TrimSpace(text)
	if header == nil {
		return ""
	}
	body := strings.TrimSuffix(strings.TrimSpace(text[header[1]:]), ";")
	tokens := vectorSchemaTokens.FindAllString(body, -1)
	for i, token := range tokens {
		if token[0] != '\'' && token[0] != '"' {
			tokens[i] = strings.ToLower(token)
		}
	}
	return strings.ToLower(strings.Join(strings.Fields(vectorSchemaHeader.FindStringSubmatch(text)[1]), " ")) + " " + strings.Join(tokens, " ")
}

// MigrateOfflineSchema joins an explicit maintenance transaction on conn. It
// never begins/commits a transaction, updates cell txid, or runs on runtime open.
// The caller MUST roll back on error and retain ownership/capture fences until
// its enclosing common-schema migration and receipt are durably published.
func MigrateOfflineSchema(ctx context.Context, conn *sql.Conn) error {
	if err := conn.Raw(func(raw any) error {
		c, ok := raw.(interface{ AutoCommit() bool })
		if !ok || c.AutoCommit() {
			return errors.New("vectorize: offline migration requires an active native transaction")
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := ValidateOfflineSchema(ctx, conn, false); err != nil {
		return err
	}
	cfg, stored, model, err := offlineVectorConfig(ctx, conn, "")
	if err != nil {
		return err
	}
	for _, name := range []string{"vectors", "meta", "metadata_indexes"} {
		if _, err := conn.ExecContext(ctx, `ALTER TABLE `+name+` RENAME TO _cf_`+name); err != nil {
			return err
		}
	}
	if _, err := conn.ExecContext(ctx, `DROP INDEX vectors_ns; CREATE INDEX _cf_vectors_ns ON _cf_vectors(ns); CREATE VIRTUAL TABLE _cf_vec USING vec1(embedding, ns); INSERT INTO _cf_vec(rowid,embedding,ns) SELECT rid,raw,ns FROM _cf_vectors ORDER BY rid`); err != nil {
		return err
	}
	if cfg.Dimensions == 0 {
		_, err := conn.ExecContext(ctx, `DROP TABLE vec`)
		return err
	}
	var rebuild any = fmt.Sprintf(`{"index":"flat","distance":%q}`, cfg.vec1Distance())
	if model != nil {
		rebuild = model
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _cf_vec(cmd,arg) VALUES('rebuild',?)`, rebuild); err != nil {
		return fmt.Errorf("vectorize: rebuild: %w", err)
	}
	var distance string
	if err := conn.QueryRowContext(ctx, `SELECT json_extract(model,'$.distance') FROM vec1cat WHERE database='main' AND name='_cf_vec'`).Scan(&distance); err != nil {
		return err
	}
	if distance != cfg.vec1Distance() {
		return errors.New("vectorize: stored ANN model distance differs from authoritative metric")
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO _cf_meta(k,v) VALUES('index_configured','1'),('index_rev',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, stored["ann_rev"]); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, `DROP TABLE vec`)
	return err
}

func offlineVectorConfig(ctx context.Context, conn *sql.Conn, prefix string) (cfg Config, stored map[string]string, model []byte, err error) {
	stored = map[string]string{}
	rows, err := conn.QueryContext(ctx, `SELECT k,v FROM `+prefix+`meta`)
	if err != nil {
		return cfg, stored, model, err
	}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			rows.Close()
			return cfg, stored, model, err
		}
		stored[k] = v
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return cfg, stored, model, err
	}
	unconfigured := stored["dimensions"] == "" && stored["metric"] == ""
	cfg.Metric = stored["metric"]
	if !unconfigured {
		cfg.Dimensions, err = strconv.Atoi(stored["dimensions"])
		if err != nil {
			return cfg, stored, model, fmt.Errorf("vectorize: invalid stored dimensions: %w", err)
		}
		if err := cfg.Validate(); err != nil {
			return cfg, stored, model, err
		}
	}
	var maxRID int64
	var invalid int
	if err := conn.QueryRowContext(ctx, `SELECT coalesce(max(rid),0),count(*) FILTER(WHERE rid<1 OR typeof(raw)<>'blob' OR length(raw)<>?) FROM `+prefix+`vectors`, cfg.Dimensions*4).Scan(&maxRID, &invalid); err != nil {
		return cfg, stored, model, err
	}
	next, err := strconv.ParseInt(stored["next_rid"], 10, 64)
	if invalid != 0 || (unconfigured && (maxRID != 0 || stored["index_configured"] != "" || stored["ann_model"] != "")) || (stored["next_rid"] != "" && (err != nil || next <= maxRID)) || (maxRID > 0 && stored["next_rid"] == "") {
		return cfg, stored, model, errors.New("vectorize: invalid authoritative vectors or next_rid")
	}
	if stored["ann_model"] == "" {
		if stored["ann_rev"] != "" {
			return cfg, stored, model, errors.New("vectorize: missing stored ANN model")
		}
		return cfg, stored, nil, nil
	}
	model, err = base64.StdEncoding.DecodeString(stored["ann_model"])
	if err != nil || len(model) == 0 || stored["ann_rev"] == "" {
		return cfg, stored, model, errors.New("vectorize: corrupt stored ANN model/revision")
	}
	// Validate the opaque model with the native engine in a disposable database.
	// No source writes are permitted during manifest-wide readonly preflight.
	probe, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return cfg, stored, model, err
	}
	defer probe.Close()
	probe.SetMaxOpenConns(1)
	if _, err := probe.ExecContext(ctx, `CREATE VIRTUAL TABLE probe USING vec1(embedding,ns); INSERT INTO probe(rowid,embedding,ns) VALUES(1,?,'')`, make([]byte, cfg.Dimensions*4)); err != nil {
		return cfg, stored, model, err
	}
	if _, err := probe.ExecContext(ctx, `INSERT INTO probe(cmd,arg) VALUES('rebuild',?)`, model); err != nil {
		return cfg, stored, model, fmt.Errorf("vectorize: invalid stored ANN model: %w", err)
	}
	var distance string
	if err := probe.QueryRowContext(ctx, `SELECT json_extract(model,'$.distance') FROM vec1cat WHERE name='probe'`).Scan(&distance); err != nil {
		return cfg, stored, model, err
	}
	if distance != cfg.vec1Distance() {
		return cfg, stored, model, errors.New("vectorize: stored ANN model distance differs from authoritative metric")
	}
	return cfg, stored, model, nil
}
