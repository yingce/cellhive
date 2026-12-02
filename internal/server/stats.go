package server

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strconv"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/control"
	"cellhive/internal/d1"
	"cellhive/internal/r2"
	"cellhive/internal/workflow"
)

func (s *Server) statsResource(ctx context.Context, ns, kind, name, id string) (control.Resource, error) {
	reader := s.BackgroundControl()
	if id != "" {
		return reader.ResourceByID(ctx, ns, kind, id)
	}
	resource, err := reader.ResourceByName(ctx, ns, kind, name)
	if errors.Is(err, control.ErrNotFound) {
		return reader.ResourceByID(ctx, ns, kind, name)
	}
	return resource, err
}

// Per-kind operator stats (ADR-157). Everything exposed here comes from a
// metadata read (PRAGMA / stat / schema / bounded listing) — no row payloads,
// no unbounded scans. Fields that would require a full scan are opt-in.
//
//	GET /v1/kv/stats       ?namespace=&name=[&prefix=][&exact=1]
//	GET /v1/d1/stats       ?namespace=&name=[&tables=1]
//	GET /v1/queue/stats    ?namespace=&name=
//	GET /v1/r2/stats       ?namespace=&bucket=[&scan=1][&prefix=][&limit=]
//	GET /v1/workflow/stats ?namespace=&name=[&exact=1]
//	GET /v1/hyperdrive/stats ?namespace=&name=
//	GET /v1/do/stats       ?namespace=[&worker=&class=]

func (s *Server) resourceStats(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch kind {
		case "kv":
			s.kvStats(w, r)
		case "d1":
			s.d1Stats(w, r)
		case "queue":
			s.queueStats(w, r)
		case "r2":
			s.r2Stats(w, r)
		case "workflow":
			s.workflowStats(w, r)
		case "hyperdrive":
			s.hyperdriveStats(w, r)
		case "vectorize":
			s.handleVectorizeStats(w, r)
		case "do":
			s.doStats(w, r)
		default:
			writeErr(w, http.StatusBadRequest, "unsupported_kind", "no stats for kind "+kind)
		}
	}
}

// resourceScope resolves a registry entry and owner-routes a read. It writes the
// error response and returns ok=false when the caller must stop.
func (s *Server) resourceScope(w http.ResponseWriter, r *http.Request, kind string) (cell.Scope, bool) {
	if !s.requireControl(w) {
		return cell.Scope{}, false
	}
	q := r.URL.Query()
	ns, name, id := q.Get("namespace"), q.Get("name"), q.Get("resource_id")
	if ns == "" || (name == "" && id == "") || (id != "" && !control.CellResourceKind(kind)) {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and a resource selector are required")
		return cell.Scope{}, false
	}
	if !s.authorizeNS(w, r, ns) {
		return cell.Scope{}, false
	}
	// The registry row lives in the single control cell. Make sure this node can
	// read it authoritatively: claim/restore an unowned or expired control scope
	// first, then resolve the declaration from the current control owner
	// (ADR-209/228/229) instead of the node's possibly stale local SQLite.
	// Skipping this made a stats request that landed on a non-owner answer 404
	// for a resource that is registered; retrying on the owner succeeded.
	if err := s.claimForRead(r.Context(), control.Scope()); err != nil {
		writeErr(w, http.StatusInternalServerError, "resource_lookup_failed", err.Error())
		return cell.Scope{}, false
	}
	var scopeStr string
	var ok bool
	var err error
	if control.CellResourceKind(kind) {
		resource, lookupErr := s.statsResource(r.Context(), ns, kind, name, id)
		switch {
		case lookupErr == nil:
			scopeStr, ok = resource.Scope, true
			// Pin the selection across forwarding. A legacy peer receives
			// only the selected row's canonical name.
			if id == "" || name != resource.Name {
				q.Set("name", resource.Name)
				q.Set("resource_id", resource.ID)
				r = r.Clone(r.Context())
				r.URL.RawQuery = q.Encode()
			}
		case errors.Is(lookupErr, control.ErrNotFound) && id == "":
			scopeStr, ok, err = s.bindingFromOwner(r.Context(), ns, kind, name)
		case !errors.Is(lookupErr, control.ErrNotFound):
			err = lookupErr
		}
	} else {
		scopeStr, ok, err = s.bindingFromOwner(r.Context(), ns, kind, name)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resource_lookup_failed", err.Error())
		return cell.Scope{}, false
	}
	if !ok {
		// Revoked resources are tombstoned: stats fail closed like every other
		// binding resolution (ADR-156/157).
		writeErr(w, http.StatusNotFound, "resource_not_found", "no registered "+kind+" resource for the selector")
		return cell.Scope{}, false
	}
	scope, err := cell.ParseScope(scopeStr)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resource_scope_invalid", err.Error())
		return cell.Scope{}, false
	}
	if kind == "kv" || kind == "queue" {
		if err := s.PrepareResourceAccess(r.Context(), scope); err != nil {
			s.captureErr(w, err, "resource_unavailable")
			return cell.Scope{}, false
		}
	}
	if s.forwardRead(w, r, scope, nil) {
		return cell.Scope{}, false
	}
	return scope, true
}

func (s *Server) kvStats(w http.ResponseWriter, r *http.Request) {
	scope, ok := s.resourceScope(w, r, "kv")
	if !ok {
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	end, err := s.BeginResourceRequest(r.Context(), scope)
	if err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	defer end()
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "cell_failed", err.Error())
		return
	}
	st, err := c.KVStats(r.Context(), cellstore.KVStatsOptions{
		Prefix: r.URL.Query().Get("prefix"),
		Exact:  truthy(r.URL.Query().Get("exact")),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "kv_stats_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": scope.Namespace, "name": scope.ID, "kind": "kv", "scope": scope.String(),
		"stats": st,
	})
}

func (s *Server) d1Stats(w http.ResponseWriter, r *http.Request) {
	scope, ok := s.resourceScope(w, r, "d1")
	if !ok {
		return
	}
	if s.D1 == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_d1", "d1 store not configured")
		return
	}
	st, err := s.D1.Stats(r.Context(), scope.Namespace, scope.ID, d1.D1StatsOptions{
		TableDetail: truthy(r.URL.Query().Get("tables")),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "d1_stats_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": scope.Namespace, "name": scope.ID, "kind": "d1", "scope": scope.String(),
		"stats": st,
	})
}

// queueStats reports the ADR-156 queue depth plus the ADR-157 lag/disk fields.
func (s *Server) queueStats(w http.ResponseWriter, r *http.Request) {
	scope, ok := s.resourceScope(w, r, "queue")
	if !ok {
		return
	}
	if s.Queue == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_queue", "queue store not configured")
		return
	}
	out, err := s.queueStatusPayload(r.Context(), scope.Namespace, scope.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "queue_status_failed", err.Error())
		return
	}
	// Status has released its own admission; protect the independent disk read.
	if err := s.PrepareResourceAccess(r.Context(), scope); err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	end, err := s.BeginResourceRequest(r.Context(), scope)
	if err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	defer end()
	if ds, derr := s.Queue.DiskStats(r.Context(), scope.Namespace, scope.ID); derr == nil {
		out["disk"] = ds
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": scope.Namespace, "queue": scope.ID, "kind": "queue", "scope": scope.String(),
		"stats": out,
	})
}

func (s *Server) r2Stats(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.R2 == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_r2", "r2 store not configured")
		return
	}
	q := r.URL.Query()
	ns, bucket, id := q.Get("namespace"), q.Get("bucket"), q.Get("resource_id")
	if bucket == "" {
		bucket = q.Get("name")
	}
	if ns == "" || (bucket == "" && id == "") {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and a bucket selector are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if err := s.claimForRead(r.Context(), control.Scope()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "resource_lookup_failed", err.Error())
		return
	}
	resource, err := s.statsResource(r.Context(), ns, "r2", bucket, id)
	if errors.Is(err, control.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "resource_not_found", "no registered R2 bucket for the selector")
		return
	}
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "resource_lookup_failed", err.Error())
		return
	}
	if bucket == "" || id != "" {
		bucket = resource.ID
	}
	if !truthy(q.Get("scan")) && !q.Has("prefix") && !q.Has("limit") {
		usage, err := s.R2.Usage(r.Context(), ns, resource.ID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "r2_usage_failed", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"namespace": ns, "bucket": bucket, "kind": "r2", "stats": usage,
		})
		return
	}
	limit := 0
	if v := q.Get("limit"); v != "" {
		limit, _ = strconv.Atoi(v)
	}
	st, err := s.R2.Stats(r.Context(), ns, resource.ID, r2.StatsOptions{Prefix: q.Get("prefix"), Limit: limit})
	if err != nil {
		writeErr(w, http.StatusBadRequest, "r2_stats_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": ns, "bucket": bucket, "kind": "r2", "stats": st,
	})
}

func (s *Server) workflowStats(w http.ResponseWriter, r *http.Request) {
	scope, ok := s.resourceScope(w, r, "workflow")
	if !ok {
		return
	}
	if s.Workflows == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_workflows", "workflow store not configured")
		return
	}
	st, err := s.Workflows.Stats(r.Context(), scope.Namespace, scope.ID, workflow.StatsOptions{
		Exact: truthy(r.URL.Query().Get("exact")),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "workflow_stats_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": scope.Namespace, "name": scope.ID, "kind": "workflow", "scope": scope.String(),
		"stats": st,
	})
}

// hyperdriveStats reports registration metadata only; the sealed origin URL is
// never returned (ADR-129).
func (s *Server) hyperdriveStats(w http.ResponseWriter, r *http.Request) {
	scope, ok := s.resourceScope(w, r, "hyperdrive")
	if !ok {
		return
	}
	cfg, err := s.Control.ResourceConfig(r.Context(), scope.Namespace, "hyperdrive", scope.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "hyperdrive_stats_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": scope.Namespace, "name": scope.ID, "kind": "hyperdrive", "scope": scope.String(),
		"stats": map[string]any{"registered": true, "has_config": len(cfg) > 0},
	})
}

// doStats aggregates the (optional) durable-object index. It is a node-local,
// in-memory+index read: no DO is activated and no storage is touched.
func (s *Server) doStats(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	q := r.URL.Query()
	ns, worker, class := q.Get("namespace"), q.Get("worker"), q.Get("class")
	if ns != "" && !s.authorizeNS(w, r, ns) {
		return
	}
	classes := map[string]int{}
	workers := map[string]int{}
	total := 0
	for _, e := range s.indexedDOObjects(r.Context()) {
		if ns != "" && e.Namespace != ns {
			continue
		}
		if worker != "" && e.Worker != worker {
			continue
		}
		if class != "" && e.Class != class {
			continue
		}
		total++
		classes[e.Namespace+"/"+e.Worker+"/"+e.Class]++
		workers[e.Namespace+"/"+e.Worker]++
	}
	classList := make([]string, 0, len(classes))
	for k := range classes {
		classList = append(classList, k)
	}
	sort.Strings(classList)
	writeJSON(w, http.StatusOK, map[string]any{
		"namespace": ns, "worker": worker, "class": class, "kind": "do",
		"stats": map[string]any{
			"available":       s.Cfg.DOObjectIndex,
			"indexed_objects": total,
			"classes":         classes,
			"class_list":      classList,
			"workers":         workers,
			"source":          "object_index",
			"note":            doStatsNote(s.Cfg.DOObjectIndex),
		},
	})
}

func doStatsNote(enabled bool) string {
	if enabled {
		return "index_entries_only"
	}
	return "object_index_disabled"
}
