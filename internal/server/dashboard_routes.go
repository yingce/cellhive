package server

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"

	"cellhive/internal/control"
)

const dashboardPath = "/v1/control/dashboard/"

func (s *Server) registerDashboardRoutes(mux *http.ServeMux) {
	admin := func(method, path string, handler http.HandlerFunc) {
		mux.HandleFunc(method+" "+dashboardPath+path, s.adminAuth(handler))
	}
	binding := func(method, kind, operation string, write bool, handler http.HandlerFunc) {
		if write {
			handler = s.admit(handler)
		}
		admin(method, kind+"/"+operation, s.dashboardBinding(kind, handler))
	}
	admin("GET", "workers", s.handleControlWorkers)
	admin("GET", "resources/{kind}", s.handleDashboardResources)
	admin("GET", "releases", s.handleDashboardReleases)
	admin("GET", "logs", s.handleDashboardLogs)
	admin("GET", "do/classes", s.handleControlDOClasses)
	admin("GET", "do/objects", s.handleControlDOObjects)
	admin("GET", "do/history/points", s.handleDashboardDOHistory)
	admin("POST", "do/history/export", s.handleDashboardDOHistory)
	admin("GET", "d1/pitr/status", s.handleD1PITRStatus)

	binding("GET", "kv", "keys", false, s.handleDashboardKVKeys)
	binding("GET", "kv", "edit", false, s.handleKVEdit)
	binding("PATCH", "kv", "edit", true, s.handleKVEdit)
	binding("GET", "d1", "catalog", false, s.handleD1Catalog)
	binding("POST", "d1", "query", true, s.handleDashboardD1Query)
	binding("POST", "d1", "console", true, s.handleDashboardD1Console)
	binding("POST", "d1", "row-edit", true, s.handleDashboardD1RowEdit)
	binding("POST", "d1", "row-batch", true, s.handleDashboardD1RowBatch)
	binding("GET", "d1", "export", false, s.handleD1Export)
	binding("GET", "d1", "dump", false, s.handleD1Dump)
	binding("POST", "d1", "import", true, s.handleD1Import)
	binding("GET", "d1", "migrations", false, s.handleD1MigrationsList)
	binding("POST", "d1", "migrations", true, s.handleD1MigrationsApply)
	binding("POST", "queue", "send", true, s.handleQueueSend)
	binding("GET", "r2", "list", false, s.handleR2List)
	binding("GET", "r2", "object", false, s.handleDashboardR2Get)
	binding("PUT", "r2", "object", true, s.handleR2Put)
	binding("DELETE", "r2", "object", true, s.handleR2Delete)
	binding("POST", "vectorize", "insert", true, s.handleVectorizeInsert)
	binding("POST", "vectorize", "upsert", true, s.handleVectorizeUpsert)
	binding("POST", "vectorize", "query", false, s.handleVectorizeQuery)
	binding("POST", "vectorize", "get", false, s.handleVectorizeGet)
	binding("POST", "vectorize", "delete", true, s.handleVectorizeDelete)
	binding("GET", "vectorize", "describe", false, s.handleVectorizeDescribe)
	binding("GET", "vectorize", "list", false, s.handleVectorizeList)
}

func (s *Server) dashboardBinding(kind string, handler http.HandlerFunc) http.HandlerFunc {
	scoped := s.scopeAuth(kind)(handler)
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		ns := q.Get("ns")
		selector := scopeResourceParam[kind]
		if selector == "" {
			selector = "name"
		}
		id := q.Get(selector)
		if ns == "" || id == "" || (q.Has("namespace") && q.Get("namespace") != ns) ||
			(selector != "name" && q.Has("name") && q.Get("name") != id) {
			writeErr(w, 400, "bad_request", "explicit namespace and resource ID are required")
			return
		}
		if !s.authorizeNS(w, r, ns) || !s.requireControl(w) {
			return
		}
		if _, err := s.BackgroundControl().ResourceByID(r.Context(), ns, kind, id); err != nil {
			if errors.Is(err, control.ErrNotFound) {
				writeErr(w, 404, "resource_not_found", "resource ID is not registered in this namespace")
			} else {
				writeErr(w, 503, "resource_lookup_failed", err.Error())
			}
			return
		}
		scoped(w, r)
	}
}

func dashboardOwnerUnavailable(w http.ResponseWriter, resp *http.Response) bool {
	switch resp.StatusCode {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		writeErr(w, http.StatusBadGateway, "dashboard_owner_redirect", "The owner redirected this Dashboard request. Check the outcome before trying again.")
		return true
	}
	if resp.StatusCode != http.StatusNotFound || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
		return false
	}
	const missingRoute = "404 page not found\n"
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(missingRoute)+1)))
	if err != nil || string(body) != missingRoute {
		if err != nil {
			writeErr(w, http.StatusBadGateway, "dashboard_owner_response_failed", "The owner response could not be read.")
			return true
		}
		resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), resp.Body))
		return false
	}
	writeErr(w, http.StatusServiceUnavailable, "dashboard_owner_upgrade_required", "This Dashboard operation is temporarily unavailable on the current owner. No change was made.")
	return true
}
