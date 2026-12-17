package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/control"
	"cellhive/internal/owner"
	"cellhive/internal/scopedtoken"
	"cellhive/internal/workerbudget"
	"cellhive/internal/wranglercompat"
)

// adminAuth authenticates control-plane Bearer JWT requests and
// attaches the caller's principal for namespace authorization + audit (ADR-131).
func (s *Server) adminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := s.adminPrincipal(r)
		if !ok {
			writeErr(w, http.StatusUnauthorized, "unauthorized", "admin credential required")
			return
		}
		r = withPrincipal(r, p)
		// Namespace/platform authorization runs before the handler so it also
		// covers requests this node would forward to the control-cell owner.
		if !s.authorizeControlPath(w, r) {
			return
		}
		next(w, r)
	}
}

// pageSlice applies optional limit/offset query parameters to an admin list
// (ADR-131); default returns everything.
func pageSlice[T any](w http.ResponseWriter, r *http.Request, items []T) ([]T, bool) {
	q := r.URL.Query()
	limit, offset := 0, 0
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "bad_request", "limit must be a non-negative integer")
			return nil, false
		}
		limit = n
	}
	if v := q.Get("offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "bad_request", "offset must be a non-negative integer")
			return nil, false
		}
		offset = n
	}
	if offset >= len(items) {
		return []T{}, true
	}
	items = items[offset:]
	if limit > 0 && limit < len(items) {
		items = items[:limit]
	}
	return items, true
}

func (s *Server) requireControl(w http.ResponseWriter) bool {
	if s.Control == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_control", "control store not configured")
		return false
	}
	return true
}

// handleControlBinding is an internal point read for scoped-token ACL checks.
// A non-owner must never authorize from its stale local control SQLite.
func (s *Server) handleControlBinding(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	q := r.URL.Query()
	var pin []scopedtoken.Claims
	if q.Has("worker") || q.Has("version") || q.Has("resource") {
		version, _ := strconv.Atoi(q.Get("version"))
		p := scopedtoken.Claims{Namespace: q.Get("ns"), Kind: q.Get("kind"), Name: q.Get("name"), Worker: q.Get("worker"), Version: version, Resource: q.Get("resource")}
		if !p.Valid() || p.Resource == "" {
			writeErr(w, 400, "bad_request", "invalid fixed binding")
			return
		}
		pin = append(pin, p)
	}
	id, ok, err := s.localBinding(r.Context(), q.Get("ns"), q.Get("kind"), q.Get("name"), pin...)
	if errors.Is(err, owner.ErrNotOwner) || errors.Is(err, owner.ErrUnowned) {
		writeErr(w, http.StatusConflict, "not_owner", "control ownership changed")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "binding_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "ok": ok})
}

func decodeControl(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_json", err.Error())
		return false
	}
	return true
}

// AdminHandler builds the admin mux (mounted on the admin listener only).
func (s *Server) AdminHandler() http.Handler {
	s.adminOnce.Do(func() { s.adminHandler = s.buildAdminHandler() })
	return s.adminHandler
}

func (s *Server) buildAdminHandler() http.Handler {
	s.adminBuilds.Add(1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", s.adminAuth(func(w http.ResponseWriter, r *http.Request) {
		if s.requireAll(w, r) {
			s.handleMetrics(w, r)
		}
	}))
	// Cloudflare API shaped routes used by the stock Wrangler client. These
	// translate into the native CellHive control plane; account_id is the
	// CellHive namespace for this compatibility surface.
	s.registerCloudflareWorkerRoutes(mux)
	s.registerSandboxRegistry(mux)
	if s.Cfg.D1PITR {
		s.registerD1PITRRoutes(mux)
		s.registerDOPITRRoutes(mux)
	}
	s.registerAdminUI(mux)
	s.registerDashboardRoutes(mux)
	mux.HandleFunc("GET /v1/control/logs", s.adminAuth(s.handleLogQuery))
	mux.HandleFunc("POST /v1/control/logs/subscribe", s.adminAuth(s.handleLogSubscribe))
	mux.HandleFunc("GET /v1/control/status", s.adminAuth(s.handleControlStatus))
	mux.HandleFunc("GET /v1/control/metrics", s.adminAuth(s.handleNamespaceMetrics))
	mux.HandleFunc("GET /v1/control/hyperdrive/proxy", s.adminAuth(s.handleHyperdriveProxyStatus))
	mux.HandleFunc("POST /v1/control/app", s.adminAuth(s.handleControlApp))
	mux.HandleFunc("POST /v1/control/resource", s.adminAuth(s.handleControlResource))
	mux.HandleFunc("POST /v1/control/deploy", s.adminAuth(s.handleControlDeploy))
	mux.HandleFunc("POST /v1/control/promote", s.adminAuth(s.handleControlPromote))
	mux.HandleFunc("POST /v1/control/worker/invoke", s.adminAuth(s.handleWorkerInvoke))
	mux.HandleFunc("GET /v1/control/worker/invoke", s.adminAuth(s.handleWorkerInvokeCapability))
	mux.HandleFunc("POST /v1/control/rollback", s.adminAuth(s.handleControlRollback))
	mux.HandleFunc("POST /v1/control/route", s.adminAuth(s.handleControlRoutePut))
	mux.HandleFunc("POST /v1/control/domain", s.adminAuth(s.handleControlDomainAdd))
	mux.HandleFunc("GET /v1/control/domains", s.adminAuth(s.handleControlDomainList))
	mux.HandleFunc("POST /v1/control/service-acl", s.adminAuth(s.handleControlServiceACLPut))
	mux.HandleFunc("DELETE /v1/control/service-acl", s.adminAuth(s.handleControlServiceACLDelete))
	mux.HandleFunc("GET /v1/control/service-acls", s.adminAuth(s.handleControlServiceACLList))
	mux.HandleFunc("DELETE /v1/control/domain", s.adminAuth(s.handleControlDomainDelete))
	mux.HandleFunc("DELETE /v1/control/route", s.adminAuth(s.handleControlRouteDelete))
	mux.HandleFunc("POST /v1/control/secret", s.adminAuth(s.handleControlSecretPut))
	mux.HandleFunc("PATCH /v1/control/secrets/bulk", s.adminAuth(s.handleControlSecretsBulk))
	mux.HandleFunc("GET /v1/control/secret", s.adminAuth(s.handleControlSecretGet))
	mux.HandleFunc("DELETE /v1/control/secret", s.adminAuth(s.handleControlSecretDelete))
	mux.HandleFunc("GET /v1/control/secrets", s.adminAuth(s.handleControlSecretList))
	mux.HandleFunc("GET /v1/control/audit", s.adminAuth(s.handleControlAudit))
	mux.HandleFunc("DELETE /v1/control/app", s.adminAuth(s.handleControlAppDelete))
	mux.HandleFunc("DELETE /v1/control/worker", s.adminAuth(s.handleControlWorkerDelete))
	mux.HandleFunc("GET /v1/control/apps", s.adminAuth(s.handleControlApps))
	mux.HandleFunc("GET /v1/control/resources", s.adminAuth(s.handleControlResources))
	mux.HandleFunc("GET /v1/control/cell/export", s.adminAuth(s.handleCellExport))
	mux.HandleFunc("POST /v1/control/cell/import", s.adminAuth(s.handleCellImport))
	mux.HandleFunc("POST /v1/control/gc/retired-cron", s.adminAuth(s.handleCronBackfill))
	mux.HandleFunc("POST /v1/control/gc/scope", s.adminAuth(s.handleControlGCScope))
	mux.HandleFunc("DELETE /v1/control/resource", s.adminAuth(s.handleControlResourceDelete))
	mux.HandleFunc("GET /v1/control/queue/status", s.adminAuth(s.handleControlQueueStatus))
	mux.HandleFunc("POST /v1/control/queue/replay-dlq", s.adminAuth(s.handleControlQueueReplayDLQ))
	mux.HandleFunc("GET /v1/control/resource/cleanup", s.adminAuth(s.handleResourceCleanupStatus))
	mux.HandleFunc("POST /v1/control/resource/cleanup/retry", s.adminAuth(s.handleResourceCleanupRetry))
	mux.HandleFunc("GET /v1/control/queue/dlq/messages", s.adminAuth(s.handleControlQueueDLQPreview))
	mux.HandleFunc("POST /v1/control/queue/dlq/ack", s.adminAuth(s.handleControlQueueDLQAck))
	mux.HandleFunc("GET /v1/control/releases", s.adminAuth(s.handleControlReleases))
	mux.HandleFunc("GET /v1/control/capacity", s.adminAuth(s.handleControlCapacity))
	mux.HandleFunc("POST /v1/control/bundle", s.adminAuth(s.handleBundlePut))
	mux.HandleFunc("POST /v1/control/gc/bundles", s.adminAuth(s.handleBundleGC))
	mux.HandleFunc("POST /v1/control/gc/assets", s.adminAuth(s.handleAssetGC))
	mux.HandleFunc("POST /v1/control/asset", s.adminAuth(s.handleAssetPut))
	mux.HandleFunc("POST /v1/control/assets/batch", s.adminAuth(s.handleAssetBatch))
	mux.HandleFunc("POST /v1/control/assets/seal", s.adminAuth(s.handleAssetSeal))
	mux.HandleFunc("GET /v1/control/reclamation", s.adminAuth(s.handleReclamationStatus))
	// Per-domain resource registry + operator stats (ADR-157) mirror the
	// internal listener so the operator CLI works against the admin port.
	s.registerResourceRoutes(mux, s.adminAuth)
	// Vectorize operator surface (stats + metadata indexes); the binding data
	// API stays on the internal listener with scoped tokens.
	s.registerVectorizeRoutes(mux, false, s.adminAuth)
	// Mark requests so forwardOrClaim sends control-cell admin work to the
	// owner's admin listener (with admin credentials), never to the REST port.
	return s.interactiveHydration(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(withAdminForward(r.Context())))
	}))
}

func (s *Server) handleHyperdriveProxyStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireAll(w, r) {
		return
	}
	writeJSON(w, http.StatusOK, s.HyperdriveProxyStatus())
}

func (s *Server) handleControlStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	apps, err := s.appsForRequest(r)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "projection_failed", err.Error())
		return
	}
	apps = filterByNS(allowedNS(r.Context()), apps, func(a control.App) string { return a.Namespace })
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "apps": len(apps)})
}

// handleControlWorkerDelete removes a worker: control metadata, its assets, its
// workflow instances, and its DO classes (cold path).
func (s *Server) handleControlWorkerDelete(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	ns, worker := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and worker are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	// Serialize delete against deploy (ADR-107): hold the delete lock for the
	// duration so a concurrent deploy cannot resurrect the worker mid-delete.
	var held bool
	if err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		var e error
		held, e = s.Control.AcquireDeleteLock(r.Context(), ns, worker, "admin", 10*time.Minute)
		return e
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, "delete_lock_failed", err.Error())
		return
	}
	if held {
		writeErr(w, http.StatusConflict, "delete_in_progress", "another delete is in progress for "+ns+"/"+worker)
		return
	}
	defer func() {
		_ = s.capturedWrite(context.Background(), control.ScopeFor(ns), func() error {
			return s.Control.ReleaseDeleteLock(context.Background(), ns, worker)
		})
	}()
	// Capture bindings before deleting control metadata.
	var classes, workflows []string
	if proj, err := s.projectionStrict(r.Context()); err == nil {
		if pw, ok := proj.WorkerFor(ns, worker); ok {
			for _, b := range pw.Version.Bindings {
				if b.Type == "do" {
					cls := b.ID
					if cls == "" {
						cls = b.Name
					}
					classes = append(classes, cls)
				}
			}
		}
		for _, wt := range proj.WorkflowTargets() {
			if wt.Namespace == ns && wt.Worker == worker {
				workflows = append(workflows, wt.Name)
			}
		}
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		return s.Control.DeleteWorker(r.Context(), ns, worker, "admin")
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, "delete_failed", err.Error())
		return
	}
	s.invalidateBindings(ns)
	// Cleanup is best-effort but must be reported: a silent failure would tell
	// the operator the worker is gone while its assets/workflows remain.
	var failed []string
	assets := 0
	// Asset deletion is exclusively performed by the durable purge coordinator.
	wfDropped := 0
	for _, wf := range workflows {
		if err := s.Workflows.Drop(r.Context(), ns, wf); err != nil {
			failed = append(failed, "workflow drop "+wf+": "+err.Error())
		} else {
			wfDropped++
		}
	}
	clsDeleted := 0
	for _, cls := range classes {
		if err := s.Control.DeleteClass(r.Context(), ns, worker, cls, "admin"); err != nil {
			failed = append(failed, "class delete "+cls+": "+err.Error())
		} else {
			clsDeleted++
		}
	}
	resp := map[string]any{
		"ok": len(failed) == 0, "worker": worker, "assets_deleted": assets,
		"assets_queued":     true,
		"workflows_dropped": wfDropped, "classes_deleted": clsDeleted,
	}
	if len(failed) > 0 {
		resp["errors"] = failed
		writeJSON(w, http.StatusInternalServerError, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleControlAppDelete removes an app (namespace) and all its data.
func (s *Server) handleControlAppDelete(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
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
	var workflows []string
	if proj, err := s.projectionStrict(r.Context()); err == nil {
		for _, wt := range proj.WorkflowTargets() {
			if wt.Namespace == ns {
				workflows = append(workflows, wt.Name)
			}
		}
	}
	if err := s.capturedWrite(r.Context(), control.GlobalScope(), func() error {
		return s.Control.DeleteApp(r.Context(), ns, "admin")
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, "delete_failed", err.Error())
		return
	}
	s.invalidateBindings(ns)
	// Payload deletion belongs to the resumable purge job enqueued by
	// DeleteApp. Doing a direct prefix delete here made a 502/canceled request
	// leave a half-deleted cell (ADR-309). The job preserves resource fences and
	// owner generations and retries until every page is gone.
	var failed []string
	deleted := map[string]int{}
	wfDropped := 0
	for _, wf := range workflows {
		if err := s.Workflows.Drop(r.Context(), ns, wf); err != nil {
			failed = append(failed, "workflow drop "+wf+": "+err.Error())
		} else {
			wfDropped++
		}
	}
	if s.Store != nil {
		if err := s.Store.DeleteNamespace(r.Context(), ns); err != nil {
			failed = append(failed, "local cells: "+err.Error())
		}
	}
	resp := map[string]any{"ok": len(failed) == 0, "namespace": ns, "deleted": deleted, "workflows_dropped": wfDropped}
	if len(failed) > 0 {
		resp["errors"] = failed
		writeJSON(w, http.StatusInternalServerError, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleControlApps lists registered apps (namespaces).
func (s *Server) handleControlApps(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	apps, err := s.appsForRequest(r)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "apps_failed", err.Error())
		return
	}
	apps = filterByNS(allowedNS(r.Context()), apps, func(a control.App) string { return a.Namespace })
	apps, ok := pageSlice(w, r, apps)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"apps": apps})
}

// appsForRequest lists apps, fetching from the control-cell owner when this node
// is not the owner. The response is returned to the caller (not proxied) so the
// namespace filter always runs under the caller's own authorization.
func (s *Server) appsForRequest(r *http.Request) ([]control.App, error) {
	if err := s.claimForRead(r.Context(), control.Scope()); err != nil {
		return nil, err
	}
	request := r.Clone(r.Context())
	request.URL.Path = "/v1/control/apps"
	request.URL.RawPath = ""
	request.URL.RawQuery = ""
	resp, forwarded, err := s.fetchViaOwner(request, control.Scope())
	if !forwarded {
		return s.Control.Apps(r.Context())
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("owner apps: %s", resp.Status)
	}
	var out struct {
		Apps []control.App `json:"apps"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&out); err != nil {
		return nil, err
	}
	return out.Apps, nil
}

// handleControlResources lists a namespace's registered resources.
// handleControlResourceDelete revokes a resource registration (ADR-156). It
// refuses while a worker version still binds the resource unless force=1, so an
// accidental revoke cannot silently break a live deploy; the data cells are kept
// (a revoke stops resolution, it is not a purge).
func (s *Server) handleControlResourceDelete(w http.ResponseWriter, r *http.Request) {
	// Compatibility alias for the per-domain DELETE /v1/<kind>/resources
	// (ADR-157); the generic endpoint keeps reading the kind from the query.
	s.doResourceDelete(w, r, "")
}

func (s *Server) handleControlResources(w http.ResponseWriter, r *http.Request) {
	// Compatibility alias for GET /v1/<kind>/resources (ADR-157).
	s.doResourceList(w, r, "")
}

// handleControlCapacity returns the autoscaler's capacity recommendation from
// node lease signals (roadmap P4). Actual provisioning is external.
func (s *Server) handleControlCapacity(w http.ResponseWriter, r *http.Request) {
	if !s.requireAll(w, r) {
		return
	}
	if s.Advisor == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_advisor", "autoscaler not configured")
		return
	}
	plan, err := s.Advisor.Recommend(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "capacity_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

// handleControlReleases returns a worker's release log (newest first).
func (s *Server) handleControlReleases(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	ns, worker := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace and worker are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if r.URL.Query().Get("asset_manifest") == "1" {
		token, manifest, err := s.Control.ActiveAssetManifest(r.Context(), ns, worker)
		if err != nil {
			writeErr(w, 500, "manifest_failed", err.Error())
			return
		}
		writeJSON(w, 200, map[string]any{"asset_upload": "zip-v1", "namespace": ns, "worker": worker, "token": token, "manifest": manifest})
		return
	}
	releases, err := s.Control.Releases(r.Context(), ns, worker)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "releases_failed", err.Error())
		return
	}
	releases, ok := pageSlice(w, r, releases)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"namespace": ns, "worker": worker, "releases": releases})
}

// handleControlRoutes serves the routing projection on the internal listener
// (:7001) for user-runtime's pure-pull refresh (ADR-031).
// projectionTTL bounds cross-node staleness of the cached routing projection: a
// node that did not perform the last control write rebuilds after this long.
const projectionTTL = time.Second

// projectionCached returns the routing projection, rebuilt only when the control
// store's revision changed or the TTL expired (ADR-117). The revision is bumped
// by every control write transaction, so a local write invalidates immediately;
// the TTL bounds cross-node staleness. It serves a stale copy when the rebuild
// fails, so an unavailable cell never takes routing down.
func (s *Server) projectionCached(ctx context.Context) (control.Projection, error) {
	if s.Control == nil {
		return control.Projection{}, errors.New("control plane not configured")
	}
	rev, rerr := s.Control.Rev(ctx)
	for {
		s.projMu.Lock()
		cached, builtRev, at := s.projCache, s.projBuiltRev, s.projAt
		fresh := cached != nil && rerr == nil && rev == builtRev && time.Since(at) < projectionTTL
		if fresh {
			s.projMu.Unlock()
			return *cached, nil
		}
		if s.projBuilding != nil {
			// Another request is already rebuilding; wait instead of stampeding
			// the control cell with the same projection query.
			wait := s.projBuilding
			s.projMu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				if cached != nil {
					return *cached, nil
				}
				return control.Projection{}, ctx.Err()
			}
		}
		s.projBuilding = make(chan struct{})
		s.projMu.Unlock()

		p, err := s.Control.Projection(ctx)

		s.projMu.Lock()
		if err == nil {
			s.projCache = &p
			s.projBuiltRev = rev
			s.projAt = time.Now()
		}
		close(s.projBuilding)
		s.projBuilding = nil
		s.projMu.Unlock()
		if err != nil {
			if cached != nil {
				return *cached, nil // serve stale on error
			}
			return control.Projection{}, err
		}
		s.projRev.Store(rev)
		return p, nil
	}
}

// projectionStrict builds an authoritative projection for write paths. Unlike
// projectionCached it never serves a stale copy on a revision read failure: a
// mutation must fail rather than overwrite state derived from an old version.
func (s *Server) projectionStrict(ctx context.Context) (control.Projection, error) {
	if s.Control == nil {
		return control.Projection{}, errors.New("control plane not configured")
	}
	return s.Control.Projection(ctx)
}

// controlEtag hashes a canonical view body. Callers store it opaquely and send
// it back as If-None-Match.
func controlEtag(data []byte) string {
	sum := sha256.Sum256(data)
	return `"` + hex.EncodeToString(sum[:16]) + `"`
}

func (s *Server) handleControlRoutes(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	p, err := s.projectionCached(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "projection_failed", err.Error())
		return
	}
	w.Header().Set("etag", p.ETag)
	if inm := r.Header.Get("if-none-match"); inm != "" && inm == p.ETag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// handleControlHost serves the small per-host routing view (ADR-115): routes
// plus a pointer to each referenced worker's active version. Unknown hosts get
// 404 with an ETag so the loader can cache the negative result. Bindings/vars
// are intentionally not part of this view (see handleControlWorker).
func (s *Server) handleControlHost(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	host := control.NormalizeHost(r.URL.Query().Get("host"))
	if host == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "host is required")
		return
	}
	// Unregistered hosts never serve traffic (ADR-133: registration is
	// authorization, so a registered host routes).
	if !s.hostRegistered(r.Context(), host) {
		body, _ := json.Marshal(map[string]any{"host": host, "reason": "host_not_registered"})
		w.Header().Set("content-type", "application/json")
		w.Header().Set("etag", controlEtag(body))
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write(body)
		return
	}
	p, err := s.projectionCached(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "projection_failed", err.Error())
		return
	}
	view := p.HostView(host)
	body, err := json.Marshal(view)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "marshal_failed", err.Error())
		return
	}
	etag := controlEtag(body)
	w.Header().Set("etag", etag)
	if inm := r.Header.Get("if-none-match"); inm != "" && inm == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("content-type", "application/json")
	if len(view.Routes) == 0 {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write(body)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// handleControlWorker serves the immutable per-version execution environment of
// a worker's active version (ADR-115) by point reads, so the loader can cache
// it for the version's lifetime.
func (s *Server) handleControlWorker(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	ns := r.URL.Query().Get("ns")
	worker := r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "ns and worker are required")
		return
	}
	var view control.WorkerView
	var ok bool
	var err error
	if sha := r.URL.Query().Get("sha"); sha != "" {
		// A service binding pinned this bundle sha at deploy time (ADR-104);
		// resolve that exact immutable env.
		view, ok, err = s.Control.VersionEnvBySHA(r.Context(), ns, worker, sha)
	} else {
		version := 0
		if v := r.URL.Query().Get("version"); v != "" {
			n, cerr := strconv.Atoi(v)
			if cerr != nil || n < 0 {
				writeErr(w, http.StatusBadRequest, "bad_request", "version must be a non-negative integer")
				return
			}
			version = n
		}
		view, ok, err = s.Control.VersionEnv(r.Context(), ns, worker, version)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "worker_env_failed", err.Error())
		return
	}
	if !ok {
		writeErr(w, http.StatusNotFound, "worker_not_found", "worker has no active version")
		return
	}
	view.Vars, err = s.runtimeVars(r.Context(), ns, worker, view.Version, view.Vars)
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "worker_secret_failed", "worker secrets unavailable")
		return
	}
	body, err := json.Marshal(view)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "marshal_failed", err.Error())
		return
	}
	etag := controlEtag(body)
	w.Header().Set("etag", etag)
	if inm := r.Header.Get("if-none-match"); inm != "" && inm == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

type appCreateReq struct {
	Namespace string `json:"namespace"`
}

func (s *Server) handleControlApp(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req appCreateReq
	if !decodeControl(w, r, &req) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	var app control.App
	if err := s.capturedWrite(r.Context(), control.GlobalScope(), func() error {
		var e error
		app, e = s.Control.CreateApp(r.Context(), req.Namespace, "admin")
		return e
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "app_create_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, app)
}

type resourceCreateReq struct {
	Namespace string `json:"namespace"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Scope     string `json:"scope"`
	// ConnectionString seals the origin URL of a hyperdrive resource (ADR-129).
	// Only valid for kind=hyperdrive; never stored in plaintext.
	ConnectionString string `json:"connection_string,omitempty"`
	// Config is the kind-specific resource config (kind=vectorize:
	// {dimensions, metric, description}). Sealed server-side like every other
	// resource config.
	Config json.RawMessage `json:"config,omitempty"`
}

func (s *Server) handleControlResource(w http.ResponseWriter, r *http.Request) {
	// Compatibility alias for POST /v1/<kind>/resources (ADR-157).
	s.doResourceCreate(w, r, "")
}

type deployReq struct {
	inheritConsumerIDs bool
	StageOnly          bool                      `json:"stage_only,omitempty"`
	StageReinstall     bool                      `json:"stage_reinstall,omitempty"`
	Namespace          string                    `json:"namespace"`
	Worker             string                    `json:"worker"`
	BundleSHA          string                    `json:"bundle_sha"`
	AssetsSHA          string                    `json:"assets_sha,omitempty"`
	Bindings           []control.Binding         `json:"bindings,omitempty"`
	Vars               map[string]string         `json:"vars,omitempty"`
	CompatibilityDate  string                    `json:"compatibility_date,omitempty"`
	CompatibilityFlags []string                  `json:"compatibility_flags,omitempty"`
	Limits             *control.WorkerLimits     `json:"limits,omitempty"`
	Containers         []control.ContainerConfig `json:"containers,omitempty"`
	Consumers          []control.Consumer        `json:"consumers,omitempty"`
	Crons              []string                  `json:"crons,omitempty"`
	Assets             *control.AssetsConfig     `json:"assets,omitempty"`
	Migrations         []map[string]any          `json:"migrations,omitempty"`
	IdempotencyKey     string                    `json:"idempotency_key,omitempty"`
	// SessionPolicy ("preserve" | "restart") selects the Durable Object restart
	// behavior on deploy (ADR-107). Empty honors CELLHIVE_DO_EAGER_RESTART.
	SessionPolicy string `json:"session_policy,omitempty"`
	// DryRun validates the deploy (compatibility gate, bundle existence,
	// service-binding ACL) and returns without touching any state (ADR-148).
	DryRun bool `json:"dry_run,omitempty"`
}

// pinResourceDeclarations fixes name-based selectors to resource lifetimes.
func (s *Server) pinResourceDeclarations(ctx context.Context, req *deployReq) error {
	for i := range req.Bindings {
		b := &req.Bindings[i]
		if !control.CellResourceKind(b.Type) {
			continue
		}
		ref := b.ID
		if ref == "" {
			ref = b.Name
		}
		if !b.ResolveByName && b.Type != "kv" {
			if sc, err := cell.ParseScope(ref); err == nil && sc.Namespace == req.Namespace && sc.Class == "__"+b.Type+"__" {
				ref = sc.ID
			}
		}
		r, err := s.Control.ResolveResourceRef(ctx, req.Namespace, b.Type, ref, b.ResolveByName)
		b.UseDOResourceID = false
		if err == nil {
			// Keep explicit legacy KV scope routing for ADR-302.
			b.ID = r.ID
			b.UseDOResourceID = (b.Type == "d1" || b.Type == "r2") && r.ID != r.Name
			b.UseWorkflowID = b.Type == "workflow" && r.ID != r.Name
			if b.Type == "kv" && r.ID == r.Name && r.Scope != "" {
				b.ID = r.Scope
			}
		} else if b.ResolveByName || !errors.Is(err, control.ErrNotFound) {
			return fmt.Errorf("%s binding %s: %w", b.Type, b.Name, err)
		}
		b.ResolveByName = false
	}
	if req.inheritConsumerIDs {
		return nil
	}
	for i := range req.Consumers {
		c := &req.Consumers[i]
		for _, name := range []*string{&c.Queue, &c.DeadLetterQueue} {
			if *name == "" {
				continue
			}
			r, err := s.Control.ResolveResourceRef(ctx, req.Namespace, "queue", *name, c.ResolveByName)
			if err == nil {
				*name = r.ID
			} else if c.ResolveByName || !errors.Is(err, control.ErrNotFound) {
				return fmt.Errorf("queue consumer %s: %w", *name, err)
			}
		}
		c.ResolveByName = false
	}
	return nil
}

func (s *Server) validateDeploy(ctx context.Context, req deployReq) (wranglercompat.Result, int64) {
	in := wranglercompat.Input{
		Namespace:          req.Namespace,
		Worker:             req.Worker,
		BundleSHA:          req.BundleSHA,
		AssetsSHA:          req.AssetsSHA,
		CompatibilityDate:  req.CompatibilityDate,
		CompatibilityFlags: req.CompatibilityFlags,
		Vars:               req.Vars,
		IsRegistered: func(kind, ref string) bool {
			if !control.CellResourceKind(kind) {
				ok, err := s.Control.HasBinding(ctx, req.Namespace, kind, ref)
				return err == nil && ok
			}
			if sc, err := cell.ParseScope(ref); err == nil {
				if sc.Namespace != req.Namespace || sc.Class != "__"+kind+"__" {
					return false
				}
				if kind == "kv" {
					ok, err := s.Control.HasResourceScope(ctx, req.Namespace, kind, ref)
					return err == nil && ok
				}
				ref = sc.ID
			}
			_, err := s.Control.ResourceByID(ctx, req.Namespace, kind, ref)
			return err == nil
		},
	}
	for _, b := range req.Bindings {
		in.Bindings = append(in.Bindings, wranglercompat.Binding{Type: b.Type, Name: b.Name, ID: b.ID, ClassName: b.ClassName, Entrypoint: b.Entrypoint})
	}
	res := wranglercompat.Validate(in)
	if err := control.ValidateContainers(req.Containers, req.Bindings); err != nil {
		res.Errors = append(res.Errors, wranglercompat.Finding{
			Severity: wranglercompat.SeverityError, Code: "invalid_container", FieldPath: "containers", Message: err.Error(),
		})
	}
	res.Errors = append(res.Errors, wranglercompat.ValidateMigrations(req.Migrations)...)
	res.Errors = append(res.Errors, wranglercompat.ValidateCrons(req.Crons)...)
	res.Errors = append(res.Errors, s.validateServiceBindings(ctx, req.Namespace, req.Bindings)...)

	// Bundle must exist in the object store (content-addressed). Deploy is an
	// infrequent admin path, so a point-read here is acceptable; a future
	// bucket Stat primitive can make this cheap (docs/dev-mode.md).
	bundleSize := int64(0)
	if in.BundleSHA != "" && s.Bucket != nil {
		var err error
		bundleSize, err = s.artifactStore().BundleSize(ctx, in.BundleSHA)
		if errors.Is(err, bucket.ErrNotFound) {
			res.Errors = append(res.Errors, wranglercompat.Finding{
				Severity: wranglercompat.SeverityError, Code: "missing_bundle", FieldPath: "bundle_sha",
				Message: "bundle " + in.BundleSHA + " not found in the object store",
			})
		} else if err != nil {
			res.Errors = append(res.Errors, wranglercompat.Finding{
				Severity: wranglercompat.SeverityError, Code: "bundle_check_failed", FieldPath: "bundle_sha",
				Message: err.Error(),
			})
		}
	}
	return res, bundleSize
}

// controlFixedRuntimeCodeBytes is a conservative manifest for every fixed
// source/name byte that any current user-runtime, workflow or do-runtime
// WorkerCode path can inject. Checked-in sources currently total about 105 KiB;
// keep explicit headroom while generated binding metadata and facet classes are
// charged separately below.
const controlFixedRuntimeCodeBytes int64 = 112 * 1024

func deployPlatformConsts(bindings []control.Binding) string {
	kvNames := make([]string, 0)
	d1Names := make([]string, 0)
	r2Names := make([]string, 0)
	doNames := make([]string, 0)
	imagesNames := make([]string, 0)
	for _, binding := range bindings {
		switch binding.Type {
		case "kv":
			kvNames = append(kvNames, binding.Name)
		case "d1":
			d1Names = append(d1Names, binding.Name)
		case "r2":
			r2Names = append(r2Names, binding.Name)
		case "images":
			imagesNames = append(imagesNames, binding.Name)
		case "do":
			doNames = append(doNames, binding.Name)
		}
	}
	kvJSON, _ := json.Marshal(kvNames)
	d1JSON, _ := json.Marshal(d1Names)
	r2JSON, _ := json.Marshal(r2Names)
	doJSON, _ := json.Marshal(doNames)
	consts := ";const __cellhivePlatform = Object.freeze({ kvBindings: " + string(kvJSON) +
		", d1Bindings: " + string(d1JSON) + ", r2Bindings: " + string(r2JSON) +
		", doBindings: " + string(doJSON)
	if len(imagesNames) > 0 {
		imagesJSON, _ := json.Marshal(imagesNames)
		consts += ", imagesBindings: " + string(imagesJSON)
	}
	return consts + " });\n"
}

func deployCodeInput(req deployReq, bundleSize int64) workerbudget.CodeInput {
	fixedBytes := controlFixedRuntimeCodeBytes
	// do-runtime may generate a facet wrapper per exported DO class. This
	// intentionally overcharges its fixed statements plus repeated class name.
	for _, binding := range req.Bindings {
		if binding.Type == "do" {
			fixedBytes += 256 + int64(3*len(binding.ClassName))
		}
	}
	return workerbudget.CodeInput{
		ModuleBytes:        bundleSize,
		FixedInjectedBytes: fixedBytes,
		GeneratedWrapper:   deployPlatformConsts(req.Bindings),
	}
}

func deployBindingTokenPlaceholder(req deployReq, binding control.Binding) string {
	// Scoped tokens encode all three identity strings plus fixed claims/signature.
	// Two bytes per input byte is deliberately conservative over base64url.
	n := 128 + 2*(len(req.Namespace)+len(binding.Type)+len(binding.Name))
	return strings.Repeat("t", n)
}

func (s *Server) deployEnvEstimate(ctx context.Context, req deployReq) map[string]any {
	env := make(map[string]any, len(req.Vars)+len(req.Bindings))
	for key, value := range req.Vars {
		env[key] = value
	}
	for _, binding := range req.Bindings {
		token := deployBindingTokenPlaceholder(req, binding)
		props := map[string]any{
			"kind": binding.Type, "ns": req.Namespace, "name": binding.Name,
			"id": binding.ID, "class_name": binding.ClassName,
			"entrypoint": binding.Entrypoint, "version": binding.Version,
			"token": token,
		}
		switch binding.Type {
		case "do":
			props["worker"] = req.Worker
			props["bundle_sha"] = req.BundleSHA
			props["storage_id"] = strings.Repeat("s", 35)
			props["storage_class"] = binding.ClassName
			props["deleted"] = false
			props["version"] = "9999999999999999999"
		case "vectorize":
			props["index"] = binding.ID
		case "service":
			props["target"] = binding.ID
			props["caller_ns"] = req.Namespace
		case "hyperdrive":
			if resolved, ok := s.hyperdriveSpec(ctx, req.Namespace, binding.Name, binding.ID); ok {
				for key, value := range resolved {
					props[key] = value
				}
			}
		}
		// Mirrors WDL's serializable runtime-context stand-in: the real value is
		// a props-bound WorkerEntrypoint stub, whose user-controlled payload is props.
		env[binding.Name] = map[string]any{"__cellhiveBinding": binding.Type, "props": props}
	}
	return env
}

func (s *Server) checkDeployBudgets(ctx context.Context, req deployReq, bundleSize int64) error {
	if err := workerbudget.CheckCode(deployCodeInput(req, bundleSize)); err != nil {
		return err
	}
	envReq := req
	envReq.Vars = s.currentRuntimeVars(ctx, req.Namespace, req.Worker, req.Vars)
	return workerbudget.CheckEnv(s.deployEnvEstimate(ctx, envReq))
}

func writeDeployBudgetError(w http.ResponseWriter, err error) bool {
	var limitErr *workerbudget.LimitError
	if !errors.As(err, &limitErr) {
		return false
	}
	status := http.StatusBadRequest
	if limitErr.Code == workerbudget.CodeTooLarge {
		status = http.StatusRequestEntityTooLarge
	}
	writeJSON(w, status, map[string]any{
		"error": limitErr.Code, "actual_bytes": limitErr.Actual, "max_bytes": limitErr.Max,
	})
	return true
}

func (s *Server) handleControlDeploy(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req deployReq
	if !decodeControl(w, r, &req) {
		return
	}
	// Authorize the body namespace before validation. validateDeploy performs
	// control reads for the *body* namespace (bindings, bundle, service ACL);
	// running it first would let a credential scoped to the query namespace
	// probe another namespace for existence.
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	if p, ok := principalFrom(r.Context()); ok && p.Kind == "namespace" && req.BundleSHA != "" {
		allowed, err := s.Control.HasBundleGrant(r.Context(), req.Namespace, req.BundleSHA)
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "bundle_authorization_failed", err.Error())
			return
		}
		if !allowed {
			writeErr(w, http.StatusForbidden, "bundle_forbidden", "bundle has not been uploaded for this namespace")
			return
		}
	}
	if req.Assets != nil && req.Assets.Binding != "" {
		found := false
		for _, b := range req.Bindings {
			if b.Type == "assets" && b.Name == req.Assets.Binding {
				found = true
				break
			}
		}
		if !found {
			req.Bindings = append(req.Bindings, control.Binding{Type: "assets", Name: req.Assets.Binding, ID: req.AssetsSHA})
		}
	}
	req.inheritConsumerIDs, _ = r.Context().Value(cloudflareInheritedConsumersKey{}).(bool)
	if err := s.pinResourceDeclarations(r.Context(), &req); err != nil {
		writeErr(w, http.StatusBadRequest, "deploy_rejected", err.Error())
		return
	}
	res, bundleSize := s.validateDeploy(r.Context(), req)
	if !res.OK() {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error":    "deploy_rejected",
			"findings": res.Errors,
		})
		return
	}
	if len(req.Containers) != 0 {
		if s.Cfg.SandboxRegistryHost != "" {
			if err := s.prepareCloudflareSandboxImages(r.Context(), req.Namespace, req.Containers); err != nil {
				writeErr(w, http.StatusBadRequest, "container_image_not_ready", err.Error())
				return
			}
		} else {
			p, _ := principalFrom(r.Context())
			if p.Kind != "admin" {
				writeErr(w, http.StatusForbidden, "container_registry_required", "namespace deployments require a managed container registry")
				return
			}
			for _, container := range req.Containers {
				for _, image := range container.Images {
					if !localSandboxImage.MatchString(image) {
						writeErr(w, http.StatusBadRequest, "invalid_container_image", "expected an image built for the local OpenSandbox Docker daemon")
						return
					}
				}
			}
		}
	}
	if err := s.checkDeployBudgets(r.Context(), req, bundleSize); err != nil {
		if !writeDeployBudgetError(w, err) {
			writeErr(w, http.StatusBadRequest, "worker_budget_invalid", err.Error())
		}
		return
	}
	if req.DryRun {
		// Validation only: no migrations, no app auto-create, no version.
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "dry_run": true, "worker": req.Worker, "namespace": req.Namespace})
		return
	}
	if req.StageOnly {
		live, err := s.Control.AppActive(r.Context(), req.Namespace)
		if err != nil || !live {
			writeErr(w, http.StatusBadRequest, "app_not_active", "staged upload requires an existing active namespace")
			return
		}
	}
	if req.StageOnly && len(req.Migrations) > 0 {
		writeErr(w, http.StatusBadRequest, "staged_migration_unsupported", "DO migrations require an atomic deployment")
		return
	}
	// DO class migrations (ADR-082), the optional app auto-create (ADR-131) and
	// the version commit run inside ONE capturedWrite: a single Ensure covers
	// them and a single durability proof gates the response (ADR-271). Each step
	// used to wait on its own proof, so a deploy paid the control cell's proof
	// latency up to three times even when it committed only one new version.
	var v control.Version
	stage := "deploy"
	err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		stage = "migration"
		if err := s.applyDOMigrations(r.Context(), req); err != nil {
			return err
		}
		if s.Cfg.AutoCreateApp && !req.StageOnly {
			// A deploy may bring its own namespace so a fresh install can deploy
			// straight into it (e.g. "root"). CreateApp is idempotent, but it
			// always writes an audit row; skip that write (and its transaction)
			// when the app is already live (ADR-131, ADR-271).
			stage = "app_create"
			active, err := s.Control.AppActive(r.Context(), req.Namespace)
			if err != nil {
				return err
			}
			if !active {
				if _, err := s.Control.CreateApp(r.Context(), req.Namespace, actorFor(r.Context())); err != nil {
					return err
				}
			}
		}
		stage = "deploy"
		var e error
		v, e = s.Control.Deploy(r.Context(), req.Namespace, req.Worker, control.DeploySpec{
			StageOnly: req.StageOnly, StageReinstall: req.StageReinstall,
			BundleSHA: req.BundleSHA, AssetsSHA: req.AssetsSHA, Assets: req.Assets,
			Bindings: req.Bindings, Vars: req.Vars, Consumers: req.Consumers, Crons: req.Crons,
			IdempotencyKey: req.IdempotencyKey,
			SessionPolicy:  req.SessionPolicy,
			CompatDate:     req.CompatibilityDate,
			CompatFlags:    req.CompatibilityFlags,
			Limits:         req.Limits,
			Containers:     req.Containers,
		}, "admin")
		if e == nil && !req.StageOnly {
			// The built-in worker domain is part of the deploy. Keep it in the
			// capture section so the one proof covers it: a post-ack write would
			// leave the local cell ahead of the durable watermark and force the
			// next restart to snapshot.
			s.ensureBuiltinHost(r.Context(), req.Namespace, req.Worker, "")
		}
		return e
	})
	if err != nil {
		switch stage {
		case "migration":
			writeErr(w, http.StatusBadRequest, "migration_failed", err.Error())
		case "app_create":
			writeErr(w, http.StatusBadRequest, "app_create_failed", err.Error())
		default:
			writeErr(w, http.StatusBadRequest, "deploy_failed", err.Error())
		}
		return
	}
	s.invalidateBindings(req.Namespace)
	// Built-in worker domain (ADR-131): deploy gives the worker an immediate
	// entry point without any DNS or certificate setup. It is written inside the
	// capture section above so the deploy proof covers it (ADR-272).
	// Durable Object restart policy (ADR-107): "restart" forces an eager
	// abort/restart, "preserve" keeps resident objects until they idle out;
	// empty honors CELLHIVE_DO_EAGER_RESTART (default false = lazy restart).
	if !req.StageOnly && deployRestartPolicy(s.Cfg.DoEagerRestart, req.SessionPolicy) && v.StorageID != "" {
		s.restartDurableObjects(r.Context(), v.StorageID)
	}
	writeJSON(w, http.StatusOK, v)
}

type promoteReq struct {
	Namespace string                  `json:"namespace"`
	Worker    string                  `json:"worker"`
	Version   int                     `json:"version"`
	Guard     *control.PromotionGuard `json:"guard,omitempty"`
}

func (s *Server) handleControlPromote(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req promoteReq
	if !decodeControl(w, r, &req) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	var wk control.Worker
	if err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		var e error
		if req.Guard != nil {
			wk, e = s.Control.PromoteExact(r.Context(), req.Namespace, req.Worker, req.Version, actorFor(r.Context()), *req.Guard)
		} else {
			wk, e = s.Control.Promote(r.Context(), req.Namespace, req.Worker, req.Version, actorFor(r.Context()))
		}
		if e == nil && req.Guard == nil {
			s.ensureBuiltinHost(r.Context(), req.Namespace, req.Worker, "")
		}
		return e
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "promote_failed", err.Error())
		return
	}
	s.invalidateBindings(req.Namespace)
	writeJSON(w, http.StatusOK, wk)
}

type rollbackReq struct {
	Namespace      string `json:"namespace"`
	Worker         string `json:"worker"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

func (s *Server) handleControlRollback(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req rollbackReq
	if !decodeControl(w, r, &req) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	var wk control.Worker
	if err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		var e error
		wk, e = s.Control.RollbackWithKey(r.Context(), req.Namespace, req.Worker, req.IdempotencyKey, actorFor(r.Context()))
		return e
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "rollback_failed", err.Error())
		return
	}
	s.invalidateBindings(req.Namespace)
	writeJSON(w, http.StatusOK, wk)
}

type routeReq struct {
	Namespace string `json:"namespace"`
	Host      string `json:"host"`
	Path      string `json:"path,omitempty"`
	Worker    string `json:"worker"`
}

func (s *Server) handleControlRoutePut(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req routeReq
	if !decodeControl(w, r, &req) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		return s.Control.PutRoute(r.Context(), req.Namespace, control.Route{
			Host: req.Host, Path: req.Path, Worker: req.Worker,
		}, "admin")
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "route_put_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleControlRouteDelete(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	ns := r.URL.Query().Get("namespace")
	host := r.URL.Query().Get("host")
	var path *string
	if values, ok := r.URL.Query()["path"]; ok {
		path = &values[0]
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		return s.Control.DeleteRoute(r.Context(), ns, host, path, "admin")
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "route_delete_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type secretPutReq struct {
	Namespace string `json:"namespace"`
	Worker    string `json:"worker"`
	Key       string `json:"key"`
	Value     string `json:"value"` // base64
}

func (s *Server) checkSecretChangesBudget(ctx context.Context, ns, worker string, changes map[string]*string) error {
	view, ok, err := s.Control.VersionEnv(ctx, ns, worker, 0)
	if err != nil || !ok {
		return err // pre-deploy secrets are checked on the first deploy
	}
	vars := s.currentRuntimeVars(ctx, ns, worker, view.Vars)
	for key, value := range changes {
		if value == nil {
			delete(vars, key)
		} else {
			vars[key] = *value
		}
	}
	req := deployReq{Namespace: ns, Worker: worker, BundleSHA: view.BundleSHA, Bindings: view.Bindings, Vars: vars}
	return workerbudget.CheckEnv(s.deployEnvEstimate(ctx, req))
}

func (s *Server) handleControlSecretsBulk(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req struct {
		Namespace string             `json:"namespace"`
		Worker    string             `json:"worker"`
		Changes   map[string]*string `json:"changes"`
	}
	if !decodeLimit(w, r, &req, 1<<20) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	if err := s.checkSecretChangesBudget(r.Context(), req.Namespace, req.Worker, req.Changes); err != nil {
		if !writeDeployBudgetError(w, err) {
			writeErr(w, http.StatusBadRequest, "secret_env_check_failed", err.Error())
		}
		return
	}
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		return s.Control.PatchSecrets(r.Context(), req.Namespace, req.Worker, req.Changes, actorFor(r.Context()))
	}); err != nil {
		s.captureErr(w, err, "secret_bulk_failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleControlSecretPut(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) {
		return
	}
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var req secretPutReq
	if !decodeControl(w, r, &req) {
		return
	}
	if !s.authorizeNS(w, r, req.Namespace) {
		return
	}
	val, err := base64.StdEncoding.DecodeString(req.Value)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad_value", "value must be base64")
		return
	}
	value := string(val)
	if err := s.checkSecretChangesBudget(r.Context(), req.Namespace, req.Worker, map[string]*string{req.Key: &value}); err != nil {
		if !writeDeployBudgetError(w, err) {
			writeErr(w, http.StatusBadRequest, "secret_env_check_failed", err.Error())
		}
		return
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(req.Namespace), func() error {
		return s.Control.PutSecret(r.Context(), req.Namespace, req.Worker, req.Key, val, "admin")
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "secret_put_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleControlSecretDelete removes a secret (audited).
func (s *Server) handleControlSecretDelete(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	q := r.URL.Query()
	ns, worker, key := q.Get("namespace"), q.Get("worker"), q.Get("key")
	if ns == "" || worker == "" || key == "" {
		writeErr(w, http.StatusBadRequest, "bad_request", "namespace, worker and key are required")
		return
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		return s.Control.DeleteSecret(r.Context(), ns, worker, key, actorFor(r.Context()))
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, "secret_delete_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleControlSecretList lists a worker's secret keys (never the values).
func (s *Server) handleControlSecretList(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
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
	metas, err := s.Control.ListSecrets(r.Context(), ns, worker)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "secret_list_failed", err.Error())
		return
	}
	if metas == nil {
		metas = []control.SecretMeta{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"secrets": metas})
}

func (s *Server) handleControlSecretGet(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	ns, worker, key := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker"), r.URL.Query().Get("key")
	if !s.authorizeNS(w, r, ns) {
		return
	}
	val, err := s.Control.GetSecret(r.Context(), ns, worker, key)
	if err != nil {
		writeErr(w, http.StatusNotFound, "secret_get_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"value": base64.StdEncoding.EncodeToString(val)})
}

func (s *Server) handleControlAudit(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	q := r.URL.Query()
	ns := q.Get("namespace")
	limit := 100
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
			if limit > 1000 {
				limit = 1000
			}
		}
	}
	if !s.authorizeNS(w, r, ns) {
		return
	}
	var since int64
	if v := q.Get("since_ms"); v != "" {
		since, _ = strconv.ParseInt(v, 10, 64)
	}
	audit, err := s.Control.AuditQuery(r.Context(), ns, limit, since)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "audit_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"audit": audit})
}

// applyDOMigrations records class renames/deletes before the new version goes
// active (ADR-082).
func (s *Server) applyDOMigrations(ctx context.Context, req deployReq) error {
	for _, m := range req.Migrations {
		if list, ok := m["renamed_classes"].([]any); ok {
			for _, item := range list {
				mm, _ := item.(map[string]any)
				from, _ := mm["from"].(string)
				to, _ := mm["to"].(string)
				if err := s.Control.RenameClass(ctx, req.Namespace, req.Worker, from, to, "admin"); err != nil {
					return err
				}
			}
		}
		if list, ok := m["deleted_classes"].([]any); ok {
			for _, item := range list {
				cls, _ := item.(string)
				if err := s.Control.DeleteClass(ctx, req.Namespace, req.Worker, cls, "admin"); err != nil {
					return err
				}
			}
		}
		// Same-worker transfer moves the class's storage identity to `to`
		// (equivalent to rename; conflicts with an existing class fail closed).
		if list, ok := m["transferred_classes"].([]any); ok {
			for _, item := range list {
				mm, _ := item.(map[string]any)
				from, _ := mm["from"].(string)
				to, _ := mm["to"].(string)
				if err := s.Control.RenameClass(ctx, req.Namespace, req.Worker, from, to, "admin"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// deployRestartPolicy decides whether a deploy eagerly restarts a worker's
// Durable Objects: "restart" forces it, "preserve" forbids it, empty honors the
// configured default (ADR-107).
func deployRestartPolicy(eager bool, policy string) bool {
	switch policy {
	case "restart":
		return true
	case "preserve":
		return false
	}
	return eager
}

// restartDurableObjects asks each do-runtime to eagerly abort the storage id's
// resident objects (ADR-082). Best effort.
func (s *Server) restartDurableObjects(ctx context.Context, storageID string) {
	body, err := json.Marshal(map[string]string{"storage_id": storageID})
	if err != nil {
		return
	}
	client := s.ForwardClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	failed := 0
	for _, rt := range s.Cfg.DoRuntimes {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(rt, "/")+"/v1/do/restart", bytes.NewReader(body))
		if err != nil {
			failed++
			continue
		}
		req.Header.Set("content-type", "application/json")
		if err := s.setInternalAuthorization(req, "internal"); err != nil {
			failed++
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			failed++
			if s.Log != nil {
				s.Log.Warn("do restart failed", "runtime", rt, "storage_id", storageID, "err", err)
			}
			continue
		}
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			failed++
			if s.Log != nil {
				s.Log.Warn("do restart rejected", "runtime", rt, "storage_id", storageID, "status", resp.StatusCode)
			}
		}
	}
	if failed > 0 && s.Log != nil && failed == len(s.Cfg.DoRuntimes) {
		// The deploy already succeeded (lazy restart semantics), but silence here
		// would hide that no runtime accepted the restart request.
		s.Log.Warn("do restart: no runtime accepted the request", "storage_id", storageID, "runtimes", len(s.Cfg.DoRuntimes))
	}
}
