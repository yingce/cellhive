package server

import (
	"encoding/base64"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/d1"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
)

// handleD1Catalog reads one database's schema and registered functions without
// running a capture proof. The SQL is owned by the server.
func (s *Server) handleD1Catalog(w http.ResponseWriter, r *http.Request) {
	if !s.requireD1(w) {
		return
	}
	ns, db := s.scopeNS(r), r.URL.Query().Get("db")
	if s.forwardRead(w, r, d1.Scope(ns, db), nil) {
		return
	}
	const query = `SELECT 0, t.name, t.type, c.name, c.type, c."notnull", c.pk, c.hidden, c.cid
		FROM pragma_table_list t LEFT JOIN pragma_table_xinfo(t.name, 'main') c ON c.hidden!=1
		WHERE t.schema='main' AND t.type IN ('table','view','virtual')
		  AND substr(lower(t.name),1,4)!='_cf_' AND substr(lower(t.name),1,7)!='sqlite_'
		UNION ALL SELECT 1, name, NULL, NULL, NULL, max(builtin), NULL, NULL, NULL
		FROM pragma_function_list WHERE substr(lower(name),1,4)!='_cf_' AND lower(name)!='load_extension'
		GROUP BY name ORDER BY 1, 2, 9`
	result, err := s.D1.Query(r.Context(), ns, db, query, nil)
	if err != nil {
		s.captureErr(w, err, "d1_catalog_failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": result.Rows})
}

const d1DashboardFormat = "lossless"

type d1DashboardScalar struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

func decodeD1DashboardParams(w http.ResponseWriter, params []any) bool {
	for i, param := range params {
		fields, ok := param.(map[string]any)
		if !ok {
			continue
		}
		text, ok := fields["value"].(string)
		if ok && len(fields) == 2 {
			kind, _ := fields["type"].(string)
			switch kind {
			case "integer":
				if value, err := strconv.ParseInt(text, 10, 64); err == nil {
					params[i] = value
					continue
				}
			case "text_bytes":
				if data, err := base64.StdEncoding.DecodeString(text); err == nil {
					params[i] = string(data)
					continue
				}
			case "real":
				if value, err := strconv.ParseFloat(text, 64); err == nil && !math.IsNaN(value) {
					params[i] = d1.RealParam(value)
					continue
				}
			}
		}
		writeErr(w, http.StatusBadRequest, "invalid_d1_parameter", "invalid lossless SQLite parameter")
		return false
	}
	return true
}

func writeDashboardD1Result(w http.ResponseWriter, res d1.Result) {
	for _, row := range res.Rows {
		for i, value := range row {
			switch v := value.(type) {
			case int64:
				row[i] = d1DashboardScalar{"integer", strconv.FormatInt(v, 10)}
			case float64:
				row[i] = d1DashboardScalar{"real", strconv.FormatFloat(v, 'g', -1, 64)}
			case string:
				if !utf8.ValidString(v) {
					row[i] = d1DashboardScalar{"text_bytes", base64.StdEncoding.EncodeToString([]byte(v))}
				}
			}
		}
	}
	item := map[string]any{
		"columns": res.Columns, "rows": res.Rows, "rows_affected": res.RowsAffected,
		"last_row_id": strconv.FormatInt(res.LastInsertID, 10), "duration_ms": res.DurationMs,
		"statement_count": res.StatementCount, "bookmark": res.Bookmark,
	}
	writeJSON(w, http.StatusOK, map[string]any{"format": d1DashboardFormat, "results": []any{item}, "success": true})
}

func (s *Server) handleDashboardD1Query(w http.ResponseWriter, r *http.Request) {
	s.dashboardD1Query(w, r, false)
}

func (s *Server) handleDashboardD1Console(w http.ResponseWriter, r *http.Request) {
	s.dashboardD1Query(w, r, true)
}

func (s *Server) dashboardD1Query(w http.ResponseWriter, r *http.Request, console bool) {
	if !s.requireD1(w) {
		return
	}
	ns, db := s.scopeNS(r), r.URL.Query().Get("db")
	// Gate before reading the body so a forward carries the caller's request.
	if s.forwardOrClaim(w, r, d1.Scope(ns, db), nil) {
		return
	}
	var req d1QueryReq
	if !decodeLimit(w, r, &req, 8<<20) {
		return
	}
	if !decodeD1DashboardParams(w, req.Params) {
		return
	}
	query := s.D1.Query
	if console && cloudflareMultiSQL(req.SQL) {
		query = s.D1.Exec
	}
	var res d1.Result
	position, err := s.capturedWriteProof(r.Context(), d1.Scope(ns, db), func() error {
		var err error
		res, err = query(cellstore.D1RawResults(r.Context()), ns, db, req.SQL, req.Params)
		return err
	})
	if err != nil {
		s.captureErr(w, err, "d1_error")
		return
	}
	if position.TXID != 0 {
		res.Bookmark = strconv.FormatUint(position.TXID, 10)
	}
	writeDashboardD1Result(w, res)
}

func (s *Server) handleDashboardD1RowEdit(w http.ResponseWriter, r *http.Request) {
	s.handleDashboardD1RowWrite(w, r, false)
}

func (s *Server) handleDashboardD1RowBatch(w http.ResponseWriter, r *http.Request) {
	s.handleDashboardD1RowWrite(w, r, true)
}

func (s *Server) handleDashboardD1RowWrite(w http.ResponseWriter, r *http.Request, batch bool) {
	if !s.requireD1(w) {
		return
	}
	ns, db := s.scopeNS(r), r.URL.Query().Get("db")
	if s.forwardOrClaim(w, r, d1.Scope(ns, db), nil) {
		return
	}
	var statements []d1.Statement
	if batch {
		var req d1BatchReq
		if !decodeLimit(w, r, &req, 8<<20) {
			return
		}
		if len(req.Statements) == 0 || len(req.Statements) > 25 {
			writeErr(w, http.StatusBadRequest, "invalid_row_batch", "Select between 1 and 25 rows.")
			return
		}
		statements = req.Statements
	} else {
		var req d1.Statement
		if !decodeLimit(w, r, &req, 8<<20) {
			return
		}
		statements = []d1.Statement{req}
	}
	for _, statement := range statements {
		if !decodeD1DashboardParams(w, statement.Params) {
			return
		}
	}
	var res []d1.Result
	position, err := s.capturedWriteProof(r.Context(), d1.Scope(ns, db), func() error {
		var e error
		res, e = s.D1.RowBatch(r.Context(), ns, db, statements)
		return e
	})
	if errors.Is(err, d1.ErrRowConflict) {
		writeErr(w, http.StatusConflict, "row_conflict", "The row changed or is no longer available. Refresh the table and try again.")
		return
	}
	if err != nil {
		s.captureErr(w, err, "d1_error")
		return
	}
	if position.TXID != 0 {
		for i := range res {
			res[i].Bookmark = strconv.FormatUint(position.TXID, 10)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": res, "success": true})
}

func (s *Server) handleD1PITRStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil || sc.Class != "__d1__" {
		writeErr(w, 400, "bad_scope", "physical D1 scope required")
		return
	}
	if !s.authorizeNS(w, r, sc.Namespace) || !s.requireControl(w) {
		return
	}
	if _, err := s.BackgroundControl().ResourceByID(ctx, sc.Namespace, "d1", sc.ID); err != nil {
		writePITRError(w, err)
		return
	}
	if s.Owner != nil {
		o, _, err := s.Owner.Resolve(ctx, sc)
		if err != nil && !errors.Is(err, owner.ErrUnowned) {
			writePITRError(w, err)
			return
		}
		if err == nil && o.Node != s.Cfg.NodeID && s.routeLive(ctx, sc, o, time.Now()) {
			if !s.forwardAdmin(w, r, sc, nil) {
				writeErr(w, 503, "pitr_unavailable", "database owner changed during status lookup")
			}
			return
		}
	}
	out := map[string]any{
		"configured":   s.Cfg.D1PITR && s.Bucket != nil,
		"can_bookmark": s.Cfg.D1PITR && s.Bucket != nil && s.PITRSync != nil,
		"can_replace":  false,
	}
	if s.Bucket != nil {
		archive := pitr.New(s.Bucket)
		point, _, err := archive.Cursor(ctx, sc)
		if err != nil && !errors.Is(err, pitr.ErrNotFound) {
			writePITRError(w, err)
			return
		}
		out["published"] = err == nil
		if err == nil {
			out["latest"] = point
		}
	}
	writeJSON(w, http.StatusOK, out)
}
