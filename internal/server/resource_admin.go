package server

import (
	"errors"
	"net/http"

	"cellhive/internal/control"
	"cellhive/internal/hyperdriveauth"
	"cellhive/internal/proxysql"
	"cellhive/internal/vectorize"
)

// Per-domain resource registry endpoints (ADR-157). Each binding kind exposes
// the same registry operations under its own path:
//
//	POST   /v1/<kind>/resources   register a resource
//	GET    /v1/<kind>/resources   list resources (namespace required)
//	DELETE /v1/<kind>/resources   revoke a resource (+ ?force=1)
//	GET    /v1/<kind>/stats       cheap operator stats (see stats.go)
//
// The kind is fixed by the path, so clients never repeat it in the body. The
// generic /v1/control/resource* endpoints remain as compatibility aliases and
// delegate here with kind "".

// registryKinds are the kinds that own a resource registry entry (kind=do has
// no registry).
var registryKinds = []string{"kv", "d1", "queue", "r2", "workflow", "hyperdrive", "vectorize"}

// statsKinds additionally covers kinds without a registry entry.
var statsKinds = []string{"kv", "d1", "queue", "r2", "workflow", "hyperdrive", "vectorize", "do"}

// registerResourceRoutes wires one set of registry+stats routes per kind. wrap
// is the auth middleware of the mux being built (internal s.auth / admin
// s.adminAuth), so the same surface is available on both listeners.
func (s *Server) registerResourceRoutes(mux *http.ServeMux, wrap func(http.HandlerFunc) http.HandlerFunc) {
	for _, kind := range registryKinds {
		k := kind
		mux.HandleFunc("POST /v1/"+k+"/resources", wrap(s.resourceCreate(k)))
		mux.HandleFunc("GET /v1/"+k+"/resources", wrap(s.resourceList(k)))
		mux.HandleFunc("DELETE /v1/"+k+"/resources", wrap(s.resourceDelete(k)))
	}
	for _, kind := range statsKinds {
		k := kind
		mux.HandleFunc("GET /v1/"+k+"/stats", wrap(s.resourceStats(k)))
	}
	// Queue dead-letter replay lives with the rest of the queue operations.
	mux.HandleFunc("POST /v1/queue/dead-letters/replay", wrap(s.handleControlQueueReplayDLQ))
	mux.HandleFunc("GET /v1/queue/dead-letters", wrap(s.handleControlQueueDLQPreview))
	mux.HandleFunc("POST /v1/queue/dead-letters/ack", wrap(s.handleControlQueueDLQAck))
}

func (s *Server) resourceCreate(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { s.doResourceCreate(w, r, kind) }
}

func (s *Server) resourceList(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { s.doResourceList(w, r, kind) }
}

func (s *Server) resourceDelete(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { s.doResourceDelete(w, r, kind) }
}

// doResourceCreate registers a resource. kind=="" reads the kind from the body
// (compatibility endpoint); otherwise the path kind wins and a conflicting body
// kind is rejected.
func (s *Server) doResourceCreate(w http.ResponseWriter, r *http.Request, kind string) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req resourceCreateReq
	if !decodeControl(w, r, &req) {
		return
	}
	if kind != "" {
		if req.Kind != "" && req.Kind != kind {
			writeErr(w, http.StatusBadRequest, "bad_request",
				"body kind "+req.Kind+" does not match the /v1/"+kind+"/resources path")
			return
		}
		req.Kind = kind
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	defaultScope := defaultResourceScope(req.Namespace, req.Kind, req.Name)
	if control.CellResourceKind(req.Kind) {
		// Older clients send this value even when no scope flag was used.
		if req.Scope == defaultScope {
			req.Scope = ""
		}
	} else if req.Scope == "" {
		req.Scope = defaultScope
	}
	var cfg []byte
	if len(req.Config) > 0 && string(req.Config) != "null" {
		if req.Kind != "vectorize" {
			writeErr(w, http.StatusBadRequest, "bad_request", "config is only valid for kind=vectorize")
			return
		}
		vc, err := vectorize.ParseConfig(req.Config)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "vectorize_bad_config", err.Error())
			return
		}
		if err := vc.Validate(); err != nil {
			writeErr(w, http.StatusBadRequest, "vectorize_bad_config", err.Error())
			return
		}
		cfg = req.Config
	}
	if req.Kind == "vectorize" && len(cfg) == 0 {
		writeErr(w, http.StatusBadRequest, "vectorize_bad_config",
			"vectorize resources require config {dimensions, metric} (e.g. --dimensions 768 --metric cosine)")
		return
	}
	if req.ConnectionString != "" {
		if req.Kind != "hyperdrive" {
			writeErr(w, http.StatusBadRequest, "bad_request", "connection_string is only valid for kind=hyperdrive")
			return
		}
		if !isHyperdriveConnString(req.ConnectionString) {
			writeErr(w, http.StatusBadRequest, "bad_request",
				"connection_string must be a postgres://, postgresql:// or mysql:// URL")
			return
		}
		cfg = []byte(req.ConnectionString)
	}
	var generated hyperdriveauth.Credentials
	if req.Kind == "hyperdrive" && len(cfg) > 0 && s.Cfg.HyperdriveManagedUsers && s.Cfg.ScopeSecret != "" {
		generated = hyperdriveauth.Derive(s.Cfg.ScopeSecret, req.Namespace, req.Name)
		if err := hyperdriveauth.Provision(r.Context(), string(cfg), generated); err != nil {
			writeErr(w, http.StatusBadGateway, "hyperdrive_credentials_failed", err.Error())
			return
		}
	}
	var res control.Resource
	if err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		var e error
		if control.CellResourceKind(req.Kind) {
			res, e = s.Control.CreateCellResourceWithScope(r.Context(), req.Namespace, req.Kind, req.Name, req.Scope, cfg, "admin")
		} else {
			res, e = s.Control.CreateResourceWithConfig(r.Context(), req.Namespace, req.Kind, req.Name, req.Scope, cfg, "admin")
		}
		return e
	}); err != nil {
		if errors.Is(err, control.ErrInvalidResourceScope) {
			writeErr(w, http.StatusBadRequest, "invalid_resource_scope", err.Error())
			return
		}
		if generated.User != "" && len(cfg) > 0 {
			_ = hyperdriveauth.Deprovision(r.Context(), string(cfg), generated)
		}
		writeErr(w, http.StatusBadRequest, "resource_create_failed", err.Error())
		return
	}
	s.invalidateBindings(req.Namespace)
	if req.Kind == "hyperdrive" && s.ProxySQL != nil && len(cfg) > 0 {
		if err := s.ProxySQL.SyncOrigin(r.Context(), proxysql.Origin{
			Namespace: req.Namespace, Name: req.Name, URL: string(cfg),
			ClientUser: generated.User, ClientPassword: generated.Password,
		}); err != nil && s.Log != nil {
			s.Log.Warn("proxysql hyperdrive sync failed", "ns", req.Namespace, "resource", req.Name, "err", err)
		}
	}
	if req.Kind == "vectorize" {
		s.invalidateVectorizeConfig(req.Namespace, res.ID)
	}
	writeJSON(w, http.StatusOK, res)
}

// doResourceList lists registry entries of one kind.
func (s *Server) doResourceList(w http.ResponseWriter, r *http.Request, kind string) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	ns := r.URL.Query().Get("namespace")
	if ns == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace is required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	filter := kind
	if filter == "" {
		filter = r.URL.Query().Get("kind")
	}
	if name := r.URL.Query().Get("name"); filter == "vectorize" && name != "" {
		reader := s.BackgroundControl()
		resource, err := reader.ResourceByName(r.Context(), ns, filter, name)
		if errors.Is(err, control.ErrNotFound) {
			resource, err = reader.ResourceByID(r.Context(), ns, filter, name)
		}
		switch {
		case errors.Is(err, control.ErrNotFound):
			writeErr(w, http.StatusNotFound, "resource_not_found", "no registered Vectorize index "+name)
		case err != nil:
			writeErr(w, http.StatusServiceUnavailable, "resource_lookup_failed", err.Error())
		default:
			writeJSON(w, http.StatusOK, resource)
		}
		return
	}
	res, err := s.Control.Resources(r.Context(), ns, filter)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resources_failed", err.Error())
		return
	}
	res, ok := pageSlice(w, r, res)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"namespace": ns, "kind": filter, "resources": res})
}

// doResourceDelete revokes a registry entry (ADR-156 semantics).
func (s *Server) doResourceDelete(w http.ResponseWriter, r *http.Request, kind string) {
	if !s.requireControl(w) {
		return
	}
	q := r.URL.Query()
	ns, name := q.Get("namespace"), q.Get("name")
	if kind == "" {
		kind = q.Get("kind")
	}
	id := q.Get("resource_id")
	if ns == "" || kind == "" || (name == "" && id == "") || (id != "" && !control.CellResourceKind(kind)) {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace, kind and a resource selector are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var scope, resourceID string
	var ok bool
	var err error
	if control.CellResourceKind(kind) {
		var resource control.Resource
		if id != "" {
			name = id
			resource, err = s.Control.ResourceByID(r.Context(), ns, kind, id)
		} else {
			resource, err = s.Control.GetResource(r.Context(), ns, kind, name)
		}
		if err == nil {
			name, scope, resourceID, ok = resource.Name, resource.Scope, resource.ID, true
		} else if errors.Is(err, control.ErrNotFound) {
			if (kind == "kv" || kind == "queue") && id == "" {
				scope, ok, err = s.Control.Binding(r.Context(), ns, kind, name)
			} else {
				err = nil
			}
		}
	} else {
		scope, ok, err = s.Control.Binding(r.Context(), ns, kind, name)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resource_lookup_failed", err.Error())
		return
	}
	if !ok {
		if _, err := s.Control.ResourceCleanup(r.Context(), ns, kind, name); err == nil {
			if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
				if id != "" {
					return s.Control.DeleteResourceWithID(r.Context(), ns, kind, name, id, actorFor(r.Context()))
				}
				return s.Control.DeleteResource(r.Context(), ns, kind, name, actorFor(r.Context()))
			}); err != nil {
				s.writeResourceRevocationError(w, r, ns, kind, name, err)
				return
			}
			job, err := s.Control.ResourceCleanup(r.Context(), ns, kind, name)
			if err != nil {
				s.writeResourceRevocationError(w, r, ns, kind, name, err)
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true, "cleanup": job})
			return
		}
	}
	// The live declaration may come from a worker version rather than the
	// registry; the referencing set tells us whether revoking breaks something.
	ref := name
	if resourceID != "" {
		ref = resourceID
	}
	refs, rerr := s.Control.ResourceReferencedBy(r.Context(), ns, kind, ref, scope)
	if rerr != nil {
		writeErr(w, http.StatusInternalServerError, "resource_lookup_failed", rerr.Error())
		return
	}
	if len(refs) > 0 && !truthy(q.Get("force")) {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "resource_in_use", "namespace": ns, "kind": kind, "name": name,
			"referenced_by": refs,
			"message":       "workers still bind this resource; revoke with force=1 to stop them (their loads will fail closed)",
		})
		return
	}
	if !ok {
		writeErr(w, http.StatusNotFound, "resource_not_found", "no registered "+kind+" resource named "+name)
		return
	}
	var hyperdriveOrigin string
	var generated hyperdriveauth.Credentials
	if kind == "hyperdrive" {
		if b, err := s.Control.ResourceConfig(r.Context(), ns, kind, name); err == nil {
			hyperdriveOrigin = string(b)
		}
		if s.Cfg.HyperdriveManagedUsers && s.Cfg.ScopeSecret != "" {
			generated = hyperdriveauth.Derive(s.Cfg.ScopeSecret, ns, name)
		}
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		if resourceID != "" {
			return s.Control.DeleteResourceWithID(r.Context(), ns, kind, name, resourceID, actorFor(r.Context()))
		}
		return s.Control.DeleteResource(r.Context(), ns, kind, name, actorFor(r.Context()))
	}); err != nil {
		if errors.Is(err, control.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "resource_not_found", err.Error())
			return
		}
		if errors.Is(err, control.ErrResourceScopeShared) {
			writeErr(w, 409, "resource_scope_shared", err.Error())
			return
		}
		if kind == "kv" || kind == "queue" {
			s.writeResourceRevocationError(w, r, ns, kind, ref, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, "resource_delete_failed", err.Error())
		return
	}
	s.invalidateBindings(ns)
	if kind == "hyperdrive" && s.ProxySQL != nil && hyperdriveOrigin != "" {
		if err := s.ProxySQL.Remove(r.Context(), ns, name, hyperdriveOrigin, generated.User); err != nil && s.Log != nil {
			s.Log.Warn("proxysql hyperdrive remove failed", "ns", ns, "resource", name, "err", err)
		}
	}
	if kind == "hyperdrive" && hyperdriveOrigin != "" && generated.User != "" {
		if err := hyperdriveauth.Deprovision(r.Context(), hyperdriveOrigin, generated); err != nil && s.Log != nil {
			s.Log.Warn("hyperdrive credentials deprovision failed", "ns", ns, "resource", name, "err", err)
		}
	}
	var cleanup *control.ResourceCleanup
	if kind == "kv" || kind == "queue" {
		job, err := s.Control.ResourceCleanup(r.Context(), ns, kind, ref)
		if err != nil && !errors.Is(err, control.ErrNotFound) {
			writeErr(w, 500, "cleanup_lookup_failed", err.Error())
			return
		}
		// A malformed legacy registration is revoked without a data-cleanup job
		// (ADR-269): there is no addressable physical scope to clean.
		if err == nil {
			cleanup = &job
		}
	}
	if kind == "vectorize" {
		s.invalidateVectorizeConfig(ns, ref)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "namespace": ns, "kind": kind, "name": name,
		"referenced_by": refs, "forced": len(refs) > 0,
		"cleanup": cleanup,
	})
}

// defaultResourceScope mirrors the CLI default: <ns>/__<kind>__/<name>.
func defaultResourceScope(ns, kind, name string) string {
	if ns == "" || kind == "" || name == "" {
		return ""
	}
	return ns + "/__" + kind + "__/" + name
}

// A local pending row is useful retry identity, not evidence of a durable ACK.
func (s *Server) writeResourceRevocationError(w http.ResponseWriter, r *http.Request, ns, kind, name string, err error) {
	body := map[string]any{"error": "resource_revocation_failed", "message": err.Error()}
	if job, lookupErr := s.Control.ResourceCleanup(r.Context(), ns, kind, name); lookupErr == nil {
		body["cleanup"] = job
	}
	writeJSON(w, http.StatusServiceUnavailable, body)
}
