package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/pitr"
)

const d1PITRPath = "/v1/control/d1/pitr/"

func (s *Server) registerD1PITRRoutes(mux *http.ServeMux) {
	for _, route := range []string{"POST " + d1PITRPath + "enable", "POST " + d1PITRPath + "bookmark", "GET " + d1PITRPath + "bookmark", "GET " + d1PITRPath + "points", "GET " + d1PITRPath + "resolve", "POST " + d1PITRPath + "restore"} {
		mux.HandleFunc(route, s.adminAuth(s.handleD1PITR))
	}
}

func (s *Server) handleD1PITR(w http.ResponseWriter, r *http.Request) {
	ctx, q := r.Context(), r.URL.Query()
	sc, err := cell.ParseScope(q.Get("scope"))
	if err != nil || sc.Class != "__d1__" {
		writeErr(w, 400, "bad_scope", "physical D1 scope required")
		return
	}
	if !s.requireControl(w) {
		return
	}
	// Restore creates a new registry entry on the control owner. A manual cut
	// runs on the database owner; that node validates the registry remotely.
	sync := r.Method == http.MethodPost && r.URL.Path != d1PITRPath+"restore"
	if !sync && s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if sync {
		_, err = s.BackgroundControl().ResourceByID(ctx, sc.Namespace, "d1", sc.ID)
	} else {
		_, err = s.Control.D1ResourceByID(ctx, sc.Namespace, sc.ID)
	}
	if err != nil {
		writePITRError(w, err)
		return
	}
	if s.Bucket == nil {
		writeErr(w, 503, "pitr_unavailable", "archive bucket unavailable")
		return
	}
	archive := pitr.New(s.Bucket)
	if sync {
		if s.PITRSync == nil {
			writeErr(w, 503, "pitr_unavailable", "archive publisher unavailable")
			return
		}
		if s.forwardOrClaim(w, r, sc, nil) {
			return
		}
		if err := s.PITRSync(ctx, sc); err != nil {
			writePITRError(w, err)
			return
		}
		point, err := archive.Resolve(ctx, sc, time.Now())
		if err != nil {
			writePITRError(w, err)
			return
		}
		writeJSON(w, 200, point)
		return
	}
	if r.URL.Path == d1PITRPath+"restore" {
		s.restoreD1PITR(w, r, sc, archive)
		return
	}
	servePITRLookup(w, r, d1PITRPath, sc, archive)
}

func servePITRLookup(w http.ResponseWriter, r *http.Request, prefix string, sc cell.Scope, archive *pitr.Archive) {
	ctx, q := r.Context(), r.URL.Query()
	var point pitr.Point
	var err error
	switch r.URL.Path {
	case prefix + "points":
		limit := 50
		if value := q.Get("limit"); value != "" {
			limit, err = strconv.Atoi(value)
			if err != nil || limit < 1 || limit > 100 {
				writeErr(w, 400, "bad_limit", "limit must be between 1 and 100")
				return
			}
		}
		points, err := archive.List(ctx, sc, q.Get("before"), limit)
		if err != nil {
			writePITRError(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"points": points})
		return
	case prefix + "resolve":
		at, err := time.Parse(time.RFC3339Nano, q.Get("at"))
		if err != nil {
			writeErr(w, 400, "bad_time", "at must be an RFC3339 timestamp")
			return
		}
		resolved, err := archive.Resolve(ctx, sc, at)
		if err != nil {
			writePITRError(w, err)
			return
		}
		point = resolved
	default:
		point, err = archive.Lookup(ctx, sc, q.Get("bookmark"))
		if err != nil {
			writePITRError(w, err)
			return
		}
	}
	writeJSON(w, 200, point)
}

func writePITRError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pitr.ErrNotFound), errors.Is(err, control.ErrNotFound):
		writeErr(w, 404, "pitr_not_found", err.Error())
	case errors.Is(err, pitr.ErrConflict), errors.Is(err, control.ErrRestoreNameExists), errors.Is(err, errImportTargetExists):
		writeErr(w, 409, "pitr_conflict", err.Error())
	default:
		writeErr(w, 503, "pitr_unavailable", err.Error())
	}
}

func (s *Server) restoreD1PITR(w http.ResponseWriter, r *http.Request, sc cell.Scope, archive *pitr.Archive) {
	ctx := r.Context()
	var req struct {
		Bookmark   string `json:"bookmark"`
		TargetName string `json:"target_name"`
	}
	if !decodeControl(w, r, &req) {
		return
	}
	target := sc
	target.ID = req.TargetName
	if req.Bookmark == "" || target.Validate() != nil {
		writeErr(w, 400, "bad_restore", "bookmark and target_name are required")
		return
	}
	if s.Store == nil || s.Owner == nil || s.Replica == nil {
		writeErr(w, 503, "no_storage", "storage and owner manager required")
		return
	}
	release, err := beginCellTransfer(ctx)
	if err != nil {
		writePITRError(w, err)
		return
	}
	defer release()
	dir, err := os.MkdirTemp("", "cellhive-d1-restore-")
	if err != nil {
		writePITRError(w, err)
		return
	}
	defer os.RemoveAll(dir)
	image, spool := filepath.Join(dir, "image.sqlite"), filepath.Join(dir, "snapshot.ltx")
	if err = archive.Restore(ctx, sc, req.Bookmark, image); err != nil {
		writePITRError(w, err)
		return
	}
	if _, err = encodeImportedSQLite(ctx, image, spool, false, s.Store.NativeSchema); err != nil {
		writePITRError(w, err)
		return
	}
	st, err := os.Stat(spool)
	if err != nil {
		writePITRError(w, err)
		return
	}
	var resource control.Resource
	err = s.capturedWrite(ctx, control.ScopeFor(sc.Namespace), func() error {
		resource, err = s.Control.CreateRestoredD1(ctx, sc.Namespace, req.TargetName, sc.ID, actorFor(ctx), func(target cell.Scope) error {
			return s.installRestoredD1(ctx, target, spool, st.Size())
		})
		return err
	})
	if err != nil {
		writePITRError(w, err)
		return
	}
	s.invalidateBindings(sc.Namespace)
	writeJSON(w, http.StatusCreated, resource)
}

func (s *Server) installRestoredD1(ctx context.Context, sc cell.Scope, spool string, size int64) error {
	// A fresh UUID is private until the control registration is published. The store
	// gate in publishNewCellSnapshot fences concurrent cold activation.
	o, err := s.Owner.Claim(ctx, sc, time.Now())
	if err != nil {
		return err
	}
	return s.publishNewCellSnapshot(ctx, sc, o.Epoch, o.Epoch, spool, size, func() error { return nil })
}
