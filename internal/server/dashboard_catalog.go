package server

import (
	"net/http"
	"strconv"
	"strings"

	"cellhive/internal/control"
)

const dashboardPageSize = 50

func dashboardPage[T any](items []T, key func(T) string) ([]T, string) {
	if items == nil {
		return []T{}, ""
	}
	if len(items) <= dashboardPageSize {
		return items, ""
	}
	return items[:dashboardPageSize], key(items[dashboardPageSize-1])
}

func (s *Server) handleControlWorkers(w http.ResponseWriter, r *http.Request) {
	namespace := r.URL.Query().Get("namespace")
	if namespace == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace is required")
		return
	}
	if !s.authorizeNS(w, r, namespace) || !s.requireControl(w) || s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	q := r.URL.Query()
	// Queue consumer selection needs the complete existing worker catalogue.
	if q.Get("all") == "1" {
		workers, err := s.Control.Workers(r.Context(), namespace)
		if err != nil {
			writeErr(w, 503, "workers_failed", err.Error())
			return
		}
		writeJSON(w, 200, map[string]any{"workers": workers})
		return
	}
	workers, err := s.Control.WorkersPage(r.Context(), namespace, q.Get("after"), q.Get("search"), q.Get("detail"), dashboardPageSize+1)
	if err != nil {
		writeErr(w, 503, "workers_failed", err.Error())
		return
	}
	workers, next := dashboardPage(workers, func(worker control.Worker) string { return worker.Name })
	writeJSON(w, 200, map[string]any{"workers": workers, "next": next})
}

func (s *Server) handleControlDOClasses(w http.ResponseWriter, r *http.Request) {
	namespace := r.URL.Query().Get("namespace")
	if namespace == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace is required")
		return
	}
	if !s.authorizeNS(w, r, namespace) || !s.requireControl(w) || s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	classes, err := s.Control.DOClasses(r.Context(), namespace)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "do_classes_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"classes": classes})
}

func (s *Server) handleControlDOObjects(w http.ResponseWriter, r *http.Request) {
	namespace := r.URL.Query().Get("namespace")
	if namespace == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace is required")
		return
	}
	if !s.authorizeNS(w, r, namespace) {
		return
	}
	objects, runtimes, indexStatus := s.dashboardDOObjects(r.Context(), namespace)
	writeJSON(w, http.StatusOK, map[string]any{
		"objects": objects, "index_enabled": s.Cfg.DOObjectIndex, "index_status": indexStatus,
		"runtimes_responded": runtimes, "runtimes_configured": len(s.Cfg.DoRuntimes),
	})
}

func (s *Server) handleDashboardResources(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns, kind := q.Get("namespace"), r.PathValue("kind")
	if ns == "" || (!control.CellResourceKind(kind) && kind != "hyperdrive") {
		writeErr(w, 400, "bad_request", "namespace and supported resource kind are required")
		return
	}
	if !s.authorizeNS(w, r, ns) || !s.requireControl(w) || s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	resources, err := s.Control.ResourcesPage(r.Context(), ns, kind, q.Get("after"), q.Get("search"), q.Get("detail"), q.Get("detail_name"), dashboardPageSize+1)
	if err != nil {
		writeErr(w, 503, "resources_failed", err.Error())
		return
	}
	resources, next := dashboardPage(resources, func(resource control.ResourceRef) string { return resource.Name })
	writeJSON(w, 200, map[string]any{"resources": resources, "next": next})
}

func (s *Server) handleDashboardReleases(w http.ResponseWriter, r *http.Request) {
	ns, worker := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and worker are required")
		return
	}
	if !s.authorizeNS(w, r, ns) || !s.requireControl(w) || s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	q := r.URL.Query()
	before := 0
	if value := q.Get("before"); value != "" {
		var err error
		before, err = strconv.Atoi(value)
		if err != nil || before <= 0 {
			writeErr(w, http.StatusBadRequest, "bad_cursor", "invalid Worker version cursor")
			return
		}
	}
	releases, err := s.Control.ReleasesPage(r.Context(), ns, worker, before, dashboardPageSize+1)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "releases_failed", err.Error())
		return
	}
	releases, next := dashboardPage(releases, func(release control.Release) string { return strconv.Itoa(release.Version) })
	writeJSON(w, http.StatusOK, map[string]any{"releases": releases, "next": next})
}

func (s *Server) handleDashboardLogs(w http.ResponseWriter, r *http.Request) {
	if s.Logs == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_logs", "log buffer not configured")
		return
	}
	q := r.URL.Query()
	ns, worker := q.Get("namespace"), q.Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and worker are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	var instance string
	var before uint64
	if cursor := q.Get("before"); cursor != "" {
		token, seq, ok := strings.Cut(cursor, ".")
		var err error
		before, err = strconv.ParseUint(seq, 10, 64)
		if !ok || err != nil || before == 0 {
			writeErr(w, http.StatusBadRequest, "bad_cursor", "invalid log history cursor")
			return
		}
		instance = token
	} else {
		s.PullRuntimeLogs(r.Context(), ns, worker)
	}
	entries, next, current := s.Logs.History(ns, worker, before, 100)
	if before != 0 && instance != current {
		writeErr(w, http.StatusConflict, "log_cursor_changed", "The node's log buffer changed. Return to the latest logs.")
		return
	}
	cursor := ""
	if next != 0 {
		cursor = current + "." + strconv.FormatUint(next, 10)
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries, "next": cursor, "node": s.Cfg.NodeID})
}
