package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/pitr"
)

const doPITRPath = "/v1/control/do/pitr/"

func (s *Server) registerDOPITRRoutes(mux *http.ServeMux) {
	for _, route := range []string{"POST enable", "POST bookmark", "GET bookmark", "GET points", "GET resolve", "POST restore"} {
		method, name, _ := strings.Cut(route, " ")
		mux.HandleFunc(method+" "+doPITRPath+name, s.adminAuth(s.handleDOPITR))
	}
}

func (s *Server) handleDOPITR(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err == nil {
		_, _, err = cell.NativeDOIdentity(sc)
	}
	if err != nil {
		writeErr(w, 400, "bad_scope", "physical DO data scope required")
		return
	}
	if s.Bucket == nil {
		writeErr(w, 503, "pitr_unavailable", "archive bucket unavailable")
		return
	}
	shard, err := s.doPITRShard(ctx, sc)
	if err != nil {
		writePITRError(w, err)
		return
	}
	archive := pitr.New(s.Bucket)
	switch r.Method + " " + r.URL.Path {
	case "POST " + doPITRPath + "enable", "POST " + doPITRPath + "bookmark":
		if err = s.syncDOPITR(ctx, archive, sc, shard, true); err != nil {
			writePITRError(w, err)
			return
		}
		point, err := archive.Resolve(ctx, sc, time.Now())
		if err != nil {
			writePITRError(w, err)
			return
		}
		writeJSON(w, 200, point)
	case "POST " + doPITRPath + "restore":
		s.exportDOPITR(w, r, sc, archive, 0)
	default:
		servePITRLookup(w, r, doPITRPath, sc, archive)
	}
}

func (s *Server) doPITRShard(ctx context.Context, sc cell.Scope) (cell.Scope, error) {
	projection, err := s.BackgroundControl().ProjectionStrict(ctx)
	if err != nil {
		return cell.Scope{}, err
	}
	return nativeDOShard(sc, projection)
}

// SyncDOPITR catches up enrolled DO instances on the capture owner's maintenance
// loop. Source epoch and writer identity come from the DO shard authority.
func (s *Server) SyncDOPITR(ctx context.Context, sc cell.Scope) error {
	archive := pitr.New(s.Bucket)
	enabled, err := archive.Enabled(ctx, sc)
	if err != nil {
		return err
	}
	if !enabled {
		return pitr.ErrNotFound
	}
	shard, err := s.doPITRShard(ctx, sc)
	if err != nil {
		return err
	}
	return s.syncDOPITR(ctx, archive, sc, shard, false)
}

func (s *Server) doPITRAuthority(ctx context.Context, shard cell.Scope) (pitr.Authority, error) {
	if s.Owner == nil {
		return pitr.Authority{}, errors.New("DO owner manager unavailable")
	}
	o, _, err := s.Owner.Resolve(ctx, shard)
	return pitr.Authority{Manager: s.Owner, Scope: shard, Owner: o}, err
}

func (s *Server) syncDOPITR(ctx context.Context, archive *pitr.Archive, sc, shard cell.Scope, manual bool) error {
	if s.Replica == nil {
		return errors.New("DO replica manager unavailable")
	}
	authority, err := s.doPITRAuthority(ctx, shard)
	if err != nil {
		return err
	}
	return archive.SyncReplica(ctx, s.Replica, sc, authority, 0, manual)
}

func (s *Server) exportDOPITR(w http.ResponseWriter, r *http.Request, sc cell.Scope, archive *pitr.Archive, maxBytes int64) {
	var req struct {
		Bookmark string `json:"bookmark"`
	}
	if !decodeControl(w, r, &req) {
		return
	}
	if req.Bookmark == "" {
		writeErr(w, 400, "bad_restore", "bookmark is required")
		return
	}
	release, err := beginCellTransfer(r.Context())
	if err != nil {
		writePITRError(w, err)
		return
	}
	defer release()
	dir, err := os.MkdirTemp("", "cellhive-do-pitr-")
	if err != nil {
		writePITRError(w, err)
		return
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "do.sqlite")
	if maxBytes > 0 {
		err = archive.RestoreBounded(r.Context(), sc, req.Bookmark, path, maxBytes, 2*maxBytes)
	} else {
		err = archive.Restore(r.Context(), sc, req.Bookmark, path)
	}
	if errors.Is(err, pitr.ErrRestoreBudget) {
		writeErr(w, http.StatusRequestEntityTooLarge, "do_export_too_large", "The archive exceeds the Dashboard download budget.")
		return
	}
	if err != nil {
		writePITRError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Disposition", "attachment; filename=do.sqlite")
	w.Header().Set("Content-Type", "application/vnd.sqlite3")
	http.ServeFile(w, r, path)
}
