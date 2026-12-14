package cellstore

import (
	"context"
	"database/sql/driver"
	"io"
	"strings"

	sqlite3 "github.com/mattn/go-sqlite3"
)

type tenantSQLKey struct{}

// TenantSQL marks only the tenant statement, never the enclosing host transaction.
func TenantSQL(ctx context.Context) context.Context {
	return context.WithValue(ctx, tenantSQLKey{}, true)
}

// ReservedD1Name is shared by SQL authorization and sanitized exports.
func ReservedD1Name(name string) bool {
	name = asciiLower(name)
	return strings.HasPrefix(name, "_cf_")
}

func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, s)
}

func authorizeTenantSQL(op int, a, b, text string) int {
	deny := false
	switch op {
	case sqlite3.SQLITE_READ, sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
		sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_DROP_TABLE, sqlite3.SQLITE_CREATE_VIEW, sqlite3.SQLITE_DROP_VIEW,
		sqlite3.SQLITE_CREATE_VTABLE, sqlite3.SQLITE_DROP_VTABLE, sqlite3.SQLITE_ANALYZE:
		deny = ReservedD1Name(a)
	case sqlite3.SQLITE_CREATE_INDEX, sqlite3.SQLITE_DROP_INDEX, sqlite3.SQLITE_CREATE_TRIGGER, sqlite3.SQLITE_DROP_TRIGGER:
		deny = ReservedD1Name(a) || ReservedD1Name(b)
	case sqlite3.SQLITE_ALTER_TABLE:
		deny = ReservedD1Name(b) || reservedRename(text)
	case sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH, sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_SAVEPOINT:
		deny = true
	case sqlite3.SQLITE_FUNCTION:
		deny = asciiLower(a) == "_cf_commitproof" || asciiLower(b) == "_cf_commitproof"
	case sqlite3.SQLITE_PRAGMA:
		switch asciiLower(a) {
		case "writable_schema", "schema_version", "journal_mode", "synchronous", "wal_checkpoint", "wal_autocheckpoint", "locking_mode", "temp_store", "trusted_schema", "ignore_check_constraints", "foreign_keys":
			deny = b != "" || pragmaAssignment(text, a) || asciiLower(a) == "wal_checkpoint"
		}
	}
	if deny {
		return sqlite3.SQLITE_DENY
	}
	return sqlite3.SQLITE_OK
}

// SQLite's ALTER callback contains the old name only. Tokenize identifiers,
// skipping comments, rather than matching reserved words inside SQL text.
func reservedRename(text string) bool {
	tokens := sqlPolicyTokens(text)
	for i := 0; i+5 < len(tokens); i++ {
		if asciiLower(tokens[i]) != "alter" || asciiLower(tokens[i+1]) != "table" {
			continue
		}
		j := i + 3
		if tokens[j] == "." {
			j += 2
		}
		if j+2 < len(tokens) && asciiLower(tokens[j]) == "rename" && asciiLower(tokens[j+1]) == "to" && ReservedD1Name(tokens[j+2]) {
			return true
		}
	}
	return false
}

func pragmaAssignment(text, name string) bool {
	tokens := sqlPolicyTokens(text)
	for i := 0; i+2 < len(tokens); i++ {
		if asciiLower(tokens[i]) != "pragma" {
			continue
		}
		j := i + 1
		if tokens[j+1] == "." {
			j += 2
		}
		if j+1 < len(tokens) && asciiLower(tokens[j]) == asciiLower(name) && (tokens[j+1] == "=" || tokens[j+1] == "(") {
			return true
		}
	}
	return false
}

func sqlPolicyTokens(text string) []string {
	var tokens []string
	for i := 0; i < len(text); {
		// SQLite treats a UTF-8 BOM at the start of a token as whitespace.
		// Do not strip it inside quoted names or an identifier already in progress.
		if strings.HasPrefix(text[i:], "\xEF\xBB\xBF") {
			i += 3
			continue
		}
		c := text[i]
		if c <= ' ' {
			i++
			continue
		}
		if i+1 < len(text) && text[i:i+2] == "--" {
			for i < len(text) && text[i] != '\n' {
				i++
			}
			continue
		}
		if i+1 < len(text) && text[i:i+2] == "/*" {
			j := strings.Index(text[i+2:], "*/")
			if j < 0 {
				break
			}
			i += j + 4
			continue
		}
		if c == '\'' || c == '"' || c == '`' || c == '[' {
			end := c
			if c == '[' {
				end = ']'
			}
			i++
			var token strings.Builder
			for i < len(text) {
				if text[i] == end {
					i++
					if end != ']' && i < len(text) && text[i] == end {
						token.WriteByte(end)
						i++
						continue
					}
					break
				}
				token.WriteByte(text[i])
				i++
			}
			tokens = append(tokens, token.String())
			continue
		}
		start := i
		for i < len(text) && (text[i] >= 'a' && text[i] <= 'z' || text[i] >= 'A' && text[i] <= 'Z' || text[i] >= '0' && text[i] <= '9' || text[i] == '_' || text[i] == '$' || text[i] >= 128) {
			i++
		}
		if start == i {
			i++
		}
		tokens = append(tokens, text[start:i])
	}
	return tokens
}

type d1Driver struct{ sqlite3.SQLiteDriver }

func (d *d1Driver) Open(name string) (driver.Conn, error) {
	c, err := d.SQLiteDriver.Open(name)
	if err != nil {
		return nil, err
	}
	conn := &d1Conn{SQLiteConn: c.(*sqlite3.SQLiteConn)}
	conn.RegisterAuthorizer(func(op int, a, b, database string) int {
		if result := d1Authorizer(op, a, b, database); result != sqlite3.SQLITE_OK {
			return result
		}
		if conn.tenant {
			if op == sqlite3.SQLITE_REINDEX && (ReservedD1Name(a) || conn.reservedIndexes[asciiLower(a)]) {
				return sqlite3.SQLITE_DENY
			}
			return authorizeTenantSQL(op, a, b, conn.text)
		}
		return sqlite3.SQLITE_OK
	})
	return conn, nil
}

type d1Conn struct {
	*sqlite3.SQLiteConn
	tenant          bool
	text            string
	reservedIndexes map[string]bool
}

func (c *d1Conn) policy(ctx context.Context, text string) error {
	c.tenant, c.text = false, ""
	// The pinned SQLite flag-PRAGMA implementation expires all prepared programs,
	// including cached virtual-table SQL. RegisterAuthorizer on every call would
	// instead leak a go-sqlite3 callback handle until connection close.
	if _, err := c.SQLiteConn.ExecContext(ctx, "PRAGMA writable_schema=OFF", nil); err != nil {
		return err
	}
	tenant, _ := ctx.Value(tenantSQLKey{}).(bool)
	c.reservedIndexes = nil
	// REINDEX reports only the index name, unlike CREATE/DROP INDEX. Prefetch
	// its parent outside the callback; the substring is only an optimization.
	if tenant && strings.Contains(asciiLower(text), "reindex") {
		rows, err := c.SQLiteConn.QueryContext(ctx, "SELECT name, tbl_name FROM sqlite_schema WHERE type='index'", nil)
		if err != nil {
			return err
		}
		c.reservedIndexes = make(map[string]bool)
		values := make([]driver.Value, 2)
		for {
			err := rows.Next(values)
			if err == io.EOF {
				break
			}
			if err != nil {
				rows.Close()
				return err
			}
			if ReservedD1Name(values[1].(string)) {
				c.reservedIndexes[asciiLower(values[0].(string))] = true
			}
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	c.tenant, c.text = tenant, text
	return nil
}

func (c *d1Conn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.policy(ctx, q); err != nil {
		return nil, err
	}
	return c.SQLiteConn.ExecContext(ctx, q, args)
}

type d1RawResultsKey struct{}

// D1RawResults preserves SQLite storage classes for Dashboard results. Normal
// D1 callers retain the driver's declared-type conversions.
func D1RawResults(ctx context.Context) context.Context {
	return context.WithValue(ctx, d1RawResultsKey{}, true)
}

type d1RawRows struct {
	*sqlite3.SQLiteRows
	types      []string
	converters map[int]string
}

func (r *d1RawRows) Next(dest []driver.Value) error {
	// The pinned driver exposes its declaration slice through DeclTypes.
	// Temporarily suppress its DATE/TIMESTAMP/BOOLEAN conversions while
	// database/sql holds the connection for this row. Restore metadata for
	// cached statements and ordinary queries on the same connection.
	for index := range r.converters {
		r.types[index] = ""
	}
	defer func() {
		for index, declaration := range r.converters {
			r.types[index] = declaration
		}
	}()
	return r.SQLiteRows.Next(dest)
}

func (c *d1Conn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.policy(ctx, q); err != nil {
		return nil, err
	}
	// Keep the policy during Rows.Next: virtual tables can prepare SQL lazily.
	rows, err := c.SQLiteConn.QueryContext(ctx, q, args)
	if raw, _ := ctx.Value(d1RawResultsKey{}).(bool); err == nil && raw {
		if sqliteRows, ok := rows.(*sqlite3.SQLiteRows); ok {
			types := sqliteRows.DeclTypes()
			converters := map[int]string{}
			for index, declaration := range types {
				switch declaration {
				case "date", "datetime", "timestamp", "boolean":
					converters[index] = declaration
				}
			}
			if len(converters) > 0 {
				rows = &d1RawRows{sqliteRows, types, converters}
			}
		}
	}
	return rows, err
}

func (c *d1Conn) Prepare(q string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), q)
}

func (c *d1Conn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	if err := c.policy(ctx, q); err != nil {
		return nil, err
	}
	s, err := c.SQLiteConn.PrepareContext(ctx, q)
	if err != nil {
		return nil, err
	}
	tenant, _ := ctx.Value(tenantSQLKey{}).(bool)
	return &d1Stmt{SQLiteStmt: s.(*sqlite3.SQLiteStmt), conn: c, text: q, tenant: tenant}, nil
}

func (c *d1Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *d1Conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.policy(ctx, ""); err != nil {
		return nil, err
	}
	tx, err := c.SQLiteConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &d1Tx{Tx: tx, conn: c}, nil
}

type d1Tx struct {
	driver.Tx
	conn *d1Conn
}

func (t *d1Tx) Commit() error   { t.conn.tenant, t.conn.text = false, ""; return t.Tx.Commit() }
func (t *d1Tx) Rollback() error { t.conn.tenant, t.conn.text = false, ""; return t.Tx.Rollback() }

type d1Stmt struct {
	*sqlite3.SQLiteStmt
	conn   *d1Conn
	text   string
	tenant bool
}

func (s *d1Stmt) policy(ctx context.Context) error {
	if s.tenant {
		ctx = TenantSQL(ctx)
	}
	return s.conn.policy(ctx, s.text)
}
func (s *d1Stmt) Exec(args []driver.Value) (driver.Result, error) {
	if err := s.policy(context.Background()); err != nil {
		return nil, err
	}
	return s.SQLiteStmt.Exec(args)
}
func (s *d1Stmt) Query(args []driver.Value) (driver.Rows, error) {
	if err := s.policy(context.Background()); err != nil {
		return nil, err
	}
	return s.SQLiteStmt.Query(args)
}
func (s *d1Stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := s.policy(ctx); err != nil {
		return nil, err
	}
	return s.SQLiteStmt.ExecContext(ctx, args)
}
func (s *d1Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := s.policy(ctx); err != nil {
		return nil, err
	}
	return s.SQLiteStmt.QueryContext(ctx, args)
}
