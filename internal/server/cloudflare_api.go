package server

// A small Cloudflare Workers API compatibility surface for the stock Wrangler
// client. The API intentionally translates at the edge into CellHive's native
// control requests; it does not make the control store depend on Cloudflare's
// URL or JSON conventions.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"cellhive/internal/control"
	queuepkg "cellhive/internal/queue"
)

// cloudflareAPIError carries a stable Cloudflare-compatible error code so
// metadata problems are not all reported as invalid_multipart.
type cloudflareAPIError struct {
	Code    string
	Message string
}

func (e *cloudflareAPIError) Error() string { return e.Message }

func cfErr(code, format string, args ...any) error {
	return &cloudflareAPIError{Code: code, Message: fmt.Sprintf(format, args...)}
}

func (s *Server) registerCloudflareWorkerRoutes(mux *http.ServeMux) {
	compat := s.cloudflareCFAuth
	for _, prefix := range []string{"", "/client/v4"} {
		s.registerCloudflareContainers(mux, prefix)
		mux.HandleFunc("GET "+prefix+"/memberships", compat(s.handleCloudflareMemberships))
		mux.HandleFunc("GET "+prefix+"/user/tokens/verify", compat(s.handleCloudflareTokenVerify))
		mux.HandleFunc("GET "+prefix+"/user", compat(s.handleCloudflareUser))
		mux.HandleFunc("GET "+prefix+"/accounts", compat(s.handleCloudflareAccounts))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}", compat(s.handleCloudflareWorkerDelete))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/subdomain", compat(s.handleCloudflareWorkerSubdomain))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/subdomain", compat(s.handleCloudflareWorkerScriptSubdomain))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/subdomain", compat(s.handleCloudflareWorkerScriptSubdomain))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/services/{script_name}", compat(s.handleCloudflareWorkerService))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/workers/{worker_id}", compat(s.handleCloudflareWorkerService))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/deployments", compat(s.handleCloudflareWorkerDeployments))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/deployments", compat(s.handleCloudflareWorkerDeploymentCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/settings", compat(s.handleCloudflareWorkerSettings))
		mux.HandleFunc("PATCH "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/script-settings", compat(s.handleCloudflareWorkerSettings))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}", compat(s.handleCloudflareWorkerUpload))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/content", compat(s.handleCloudflareWorkerUpload))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/versions", compat(s.handleCloudflareWorkerUpload))
		mux.HandleFunc("PATCH "+prefix+"/accounts/{account_id}/workers/workers/{worker_id}/versions/{version_id}", compat(s.handleCloudflareVersionSecretPatch))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/versions", compat(s.handleCloudflareWorkerVersions))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/versions/{version_id}", compat(s.handleCloudflareWorkerVersionGet))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/versions/{version_id}/deploy", compat(s.handleCloudflareWorkerVersionDeploy))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/schedules", compat(s.handleCloudflareWorkerSchedules))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/schedules", compat(s.handleCloudflareWorkerSchedules))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/secrets", compat(s.handleCloudflareWorkerSecrets))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/secrets/{secret_name}", compat(s.handleCloudflareWorkerSecretGet))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/secrets", compat(s.handleCloudflareWorkerSecretPut))
		mux.HandleFunc("PATCH "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/secrets-bulk", compat(s.handleCloudflareWorkerSecretBulk))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/secrets/{secret_name}", compat(s.handleCloudflareWorkerSecretDelete))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/tails", compat(s.handleCloudflareTailCreate))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/tails/{tail_id}", compat(s.handleCloudflareTailDelete))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/tails/{tail_id}/stream", s.handleCloudflareTailStream)
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workers/routes", compat(s.handleCloudflareRoutes))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/routes", compat(s.handleCloudflareRoutePut))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workers/routes/{route_id}", compat(s.handleCloudflareRoutePut))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/workers/routes/{route_id}", compat(s.handleCloudflareRouteDelete))
		// Resource APIs used by wrangler kv/d1/r2/queues create/list/delete.
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/storage/kv/namespaces", compat(s.handleCloudflareKVCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/storage/kv/namespaces", compat(s.handleCloudflareKVList))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}", compat(s.handleCloudflareResourceDelete("kv")))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/d1/database", compat(s.handleCloudflareD1Create))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/d1/database", compat(s.handleCloudflareD1List))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/d1/database/{resource_id}", compat(s.handleCloudflareResourceDelete("d1")))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/d1/database/{resource_id}", compat(s.handleCloudflareD1Get))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/d1/database/{resource_id}/query", compat(s.handleCloudflareD1Query))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/d1/database/{resource_id}/import", compat(s.handleCloudflareD1Import))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/d1/database/{resource_id}/export", compat(s.handleCloudflareD1Export))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/d1/database/{resource_id}/export/download/{download_id}", s.handleCloudflareD1ExportDownload)
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/d1/database/{resource_id}/import/upload/{upload_id}", s.handleCloudflareD1ImportUpload)
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/values/{key...}", compat(s.handleCloudflareKVValuePut))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/values/{key...}", compat(s.handleCloudflareKVValueGet))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/values/{key...}", compat(s.handleCloudflareKVValueDelete))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/keys", compat(s.handleCloudflareKVKeys))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/bulk", compat(s.handleCloudflareKVBulkPut))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/storage/kv/namespaces/{resource_id}/bulk", compat(s.handleCloudflareKVBulkDelete))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/r2/buckets", compat(s.handleCloudflareR2Create))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/r2/buckets", compat(s.handleCloudflareR2List))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/r2/buckets/{resource_id}", compat(s.handleCloudflareResourceDelete("r2")))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/r2/buckets/{resource_id}", compat(s.handleCloudflareR2Get))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/r2/buckets/{resource_id}/objects/{key...}", compat(s.handleCloudflareR2ObjectPut))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/r2/buckets/{resource_id}/objects/{key...}", compat(s.handleCloudflareR2ObjectGet))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/r2/buckets/{resource_id}/objects/{key...}", compat(s.handleCloudflareR2ObjectDelete))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/hyperdrive/configs", compat(s.hyperdriveConfigs))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/hyperdrive/configs", compat(s.hyperdriveConfigCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/hyperdrive/configs/{config_id}", compat(s.hyperdriveConfigGet))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/hyperdrive/configs/{config_id}", compat(s.hyperdriveConfigUpdate))
		mux.HandleFunc("PATCH "+prefix+"/accounts/{account_id}/hyperdrive/configs/{config_id}", compat(s.hyperdriveConfigUpdate))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/hyperdrive/configs/{config_id}", compat(s.hyperdriveConfigDelete))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/queues", compat(s.handleCloudflareQueueCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/queues", compat(s.handleCloudflareQueueList))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/queues/{resource_id}", compat(s.handleCloudflareResourceDelete("queue")))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/queues/{resource_id}", compat(s.handleCloudflareQueueGet))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/queues/{resource_id}/consumers", compat(s.handleCloudflareQueueConsumerCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/queues/{resource_id}/consumers", compat(s.handleCloudflareQueueConsumerList))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/queues/{resource_id}/consumers/{consumer_id}", compat(s.handleCloudflareQueueConsumerUpdate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/queues/{resource_id}/consumers/{consumer_id}", compat(s.handleCloudflareQueueConsumerGet))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/queues/{resource_id}/consumers/{consumer_id}", compat(s.handleCloudflareQueueConsumerDelete))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/queues/{resource_id}/purge", compat(s.handleCloudflareQueuePurge))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/queues/{resource_id}/purge", compat(s.handleCloudflareQueuePurgeStatus))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/vectorize/v2/indexes", compat(s.handleCloudflareVectorizeCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/vectorize/v2/indexes", compat(s.handleCloudflareVectorizeList))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/vectorize/v2/indexes/{index_name}", compat(s.handleCloudflareVectorizeGet))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/vectorize/v2/indexes/{index_name}", compat(s.handleCloudflareVectorizeDelete))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/vectorize/v2/indexes/{index_name}/info", compat(s.handleCloudflareVectorizeInfo))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/scripts/{script_name}/assets-upload-session", compat(s.handleCloudflareAssetsSession))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/assets/upload", s.handleCloudflareAssetsUpload)
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workers/assets/upload/{asset_hash}", s.handleCloudflareAssetsUpload)
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workflows", compat(s.handleCloudflareWorkflowList))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workflows/{workflow_name}", compat(s.handleCloudflareWorkflowGet))
		mux.HandleFunc("PUT "+prefix+"/accounts/{account_id}/workflows/{workflow_name}", compat(s.handleCloudflareWorkflowPut))
		mux.HandleFunc("DELETE "+prefix+"/accounts/{account_id}/workflows/{workflow_name}", compat(s.handleCloudflareWorkflowDelete))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances", compat(s.handleCloudflareWorkflowInstanceCreate))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances", compat(s.handleCloudflareWorkflowInstanceList))
		mux.HandleFunc("GET "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances/{instance_id}", compat(s.handleCloudflareWorkflowInstanceGet))
		mux.HandleFunc("PATCH "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances/{instance_id}/status", compat(s.handleCloudflareWorkflowInstanceStatus))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances/{instance_id}/events/{event_type}", compat(s.handleCloudflareWorkflowInstanceEvent))
		mux.HandleFunc("POST "+prefix+"/accounts/{account_id}/workflows/{workflow_name}/instances/batch/delete", compat(s.handleCloudflareWorkflowInstanceDeleteBatch))
	}
}

func (s *Server) handleCloudflareWorkerSubdomain(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "result": map[string]any{
		"subdomain": "cellhive",
	}})
}

func (s *Server) handleCloudflareWorkerScriptSubdomain(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "result": map[string]any{
		"enabled": true, "previews_enabled": false, "subdomain": "cellhive",
	}})
}

func (s *Server) handleCloudflareWorkerService(w http.ResponseWriter, r *http.Request) {
	worker := r.PathValue("script_name")
	if worker == "" {
		worker = r.PathValue("worker_id")
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "result": map[string]any{
		"id":                  worker,
		"name":                worker,
		"observability":       map[string]any{"enabled": false},
		"tail_consumers":      []any{},
		"subdomain":           map[string]any{"enabled": false, "previews_enabled": false},
		"default_environment": map[string]any{"environment": "production", "script": map[string]any{"tag": "cellhive"}},
	}})
}

func (s *Server) handleCloudflareWorkerDeployments(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	ns, worker := r.PathValue("account_id"), r.PathValue("script_name")
	events, err := s.Control.DeploymentEvents(r.Context(), ns, worker, 10)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "deployments_failed", err.Error())
		return
	}
	deployments := make([]any, 0, len(events))
	for _, event := range events {
		deployments = append(deployments, cloudflareDeploymentResult(event))
	}
	cloudflareResult(w, map[string]any{"deployments": deployments})
}

func (s *Server) handleCloudflareWorkerDeploymentCreate(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var in struct {
		Strategy string `json:"strategy"`
		Versions []struct {
			VersionID  string  `json:"version_id"`
			Percentage float64 `json:"percentage"`
		} `json:"versions"`
	}
	if !decodeLimit(w, r, &in, 1<<20) {
		return
	}
	if in.Strategy != "percentage" || len(in.Versions) != 1 || in.Versions[0].Percentage != 100 {
		writeErr(w, http.StatusBadRequest, "unsupported_traffic_split", "CellHive supports one version at 100% traffic")
		return
	}
	ns, worker := r.PathValue("account_id"), r.PathValue("script_name")
	version, err := strconv.Atoi(in.Versions[0].VersionID)
	if err != nil || version <= 0 {
		writeErr(w, http.StatusBadRequest, "invalid_version", "version_id must be a positive version number")
		return
	}
	if !s.cloudflarePromote(w, r, ns, worker, version) {
		return
	}
	events, err := s.Control.DeploymentEvents(r.Context(), ns, worker, 1)
	if err != nil || len(events) == 0 || events[0].Version != version {
		writeErr(w, http.StatusInternalServerError, "deployment_readback_failed", "committed deployment event is unavailable")
		return
	}
	cloudflareResult(w, cloudflareDeploymentResult(events[0]))
}

func (s *Server) handleCloudflareWorkerSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		cloudflareUnsupported(w, "Worker settings PATCH is unsupported; deploy the full configuration instead")
		return
	}
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	view, ok, err := s.Control.WorkerEnv(r.Context(), r.PathValue("account_id"), r.PathValue("script_name"))
	if err != nil {
		writeErr(w, 500, "settings_failed", "worker configuration unavailable")
		return
	}
	if !ok {
		writeErr(w, 404, "worker_not_found", "worker does not exist")
		return
	}
	bindings, err := s.cloudflareVersionBindings(r.Context(), view)
	if err != nil {
		writeErr(w, 500, "settings_failed", "version bindings unavailable")
		return
	}
	flags := view.CompatFlags
	if flags == nil {
		flags = []string{}
	}
	cloudflareResult(w, map[string]any{"bindings": bindings, "compatibility_date": view.CompatDate, "compatibility_flags": flags})
}

// cloudflareAuth preserves the namespace JWT and its principal across bridges.
func (s *Server) cloudflareAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := s.adminPrincipal(r)
		if !ok {
			writeErr(w, http.StatusUnauthorized, "unauthorized", "Cloudflare API token required")
			return
		}
		next(w, withPrincipal(r, p))
	}
}

// cloudflareCFAuth authenticates the CF-API caller and enforces the namespace
// from {account_id} before the handler can read, write or forward the request.
func (s *Server) cloudflareCFAuth(next http.HandlerFunc) http.HandlerFunc {
	return s.cloudflareAuth(func(w http.ResponseWriter, r *http.Request) {
		if ns := r.PathValue("account_id"); ns != "" {
			if !s.authorizeNS(w, r, ns) {
				return
			}
		}
		next(w, r)
	})
}

func (s *Server) handleCloudflareWorkerUpload(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	ns, worker := r.PathValue("account_id"), r.PathValue("script_name")
	if ns == "" || worker == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "account_id and script_name are required")
		return
	}
	metadata, module, err := parseCloudflareWorkerMultipart(r)
	if err != nil {
		var ce *cloudflareAPIError
		if errors.As(err, &ce) {
			status := http.StatusBadRequest
			if ce.Code == "payload_too_large" {
				status = http.StatusRequestEntityTooLarge
			}
			writeErr(w, status, ce.Code, ce.Message)
			return
		}
		writeErr(w, http.StatusBadRequest, "invalid_multipart", err.Error())
		return
	}
	if err := control.ValidateContainers(metadata.Containers, metadata.Bindings); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_container", err.Error())
		return
	}
	if err := s.prepareCloudflareSandboxImages(r.Context(), ns, metadata.Containers); err != nil {
		writeErr(w, http.StatusBadRequest, "container_image_not_ready", err.Error())
		return
	}
	if len(module) == 0 && metadata.Assets != nil && metadata.Assets.Binding == "" {
		// Assets-only Wrangler deployments have no main module. CellHive uses
		// a fixed 404 Worker, matching the native assets-only path.
		module = []byte(`export default { fetch() { return new Response(null, { status: 404 }); } };`)
	}
	if len(module) == 0 {
		writeErr(w, http.StatusBadRequest, "missing_module", "metadata main_module was not uploaded")
		return
	}
	st := s.artifactStore()
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_bucket", "object store not configured")
		return
	}
	if metadata.AssetsJWT != "" {
		claim, err := s.verifyAssetsClaim(r.Context(), metadata.AssetsJWT)
		if err != nil || claim.NS != ns || claim.Worker != worker {
			writeErr(w, http.StatusBadRequest, "invalid_assets", "assets token does not belong to this worker")
			return
		}
		metadata.AssetsToken = claim.Token
		data, err := st.GetAsset(r.Context(), ns, worker, claim.Token, wranglerManifestPath)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid_assets", "asset upload session missing")
			return
		}
		var manifest map[string]wranglerAsset
		if json.Unmarshal(data, &manifest) != nil {
			writeErr(w, http.StatusBadRequest, "invalid_assets", "asset manifest invalid")
			return
		}
		sealed, err := s.trySealCloudflareAssets(r.Context(), ns, worker, claim.Token, manifest)
		if err != nil {
			writeErr(w, http.StatusConflict, "assets_not_sealed", err.Error())
			return
		}
		if !sealed {
			writeErr(w, http.StatusBadRequest, "incomplete_assets", "asset upload session is incomplete")
			return
		}
	}
	sha, _, err := st.PutBundle(r.Context(), module)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "bundle_upload_failed", err.Error())
		return
	}
	if !s.requireControl(w) {
		return
	}
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error { return s.Control.GrantBundle(r.Context(), ns, sha, actorFor(r.Context())) }); err != nil {
		writeErr(w, http.StatusInternalServerError, "bundle_grant_failed", err.Error())
		return
	}

	// Wrangler's account model has no direct CellHive equivalent. The
	// compatibility contract maps account_id to namespace and creates that
	// namespace idempotently on first publish.
	if s.Control == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_control", "control store not configured")
		return
	}
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		_, err := s.Control.CreateApp(r.Context(), ns, "wrangler")
		return err
	}); err != nil {
		// CreateApp is idempotent in the control store. Preserve a real failure.
		if !strings.Contains(err.Error(), "already exists") {
			writeErr(w, http.StatusBadRequest, "namespace_create_failed", err.Error())
			return
		}
	}
	// Wrangler registers locally defined Workflows after the Worker upload.
	// Their binding must resolve during CellHive's atomic deploy, so reserve
	// that declared workflow name now. KV/D1/R2/Queue remain explicit resources.
	for _, b := range metadata.Bindings {
		if b.Type != "workflow" || b.ID == "" || b.ClassName == "" {
			continue
		}
		if _, err := s.Control.GetResource(r.Context(), ns, "workflow", b.ID); err != nil {
			if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
				_, err := s.Control.CreateCellResource(r.Context(), ns, "workflow", b.ID, nil, "wrangler")
				return err
			}); err != nil {
				writeErr(w, http.StatusBadRequest, "workflow_create_failed", err.Error())
				return
			}
		}
	}
	// Wrangler manages schedules and queue consumers through separate API
	// calls. Its code-upload metadata commonly omits both on a repeat deploy;
	// omission must not disable existing triggers while those calls run.
	if active, err := s.activeCloudflareVersionForWorker(r.Context(), ns, worker); err == nil {
		for _, name := range metadata.Inherit {
			found := false
			for _, binding := range active.Bindings {
				if binding.Name == name {
					metadata.Bindings = append(metadata.Bindings, binding)
					found = true
					break
				}
			}
			if value, ok := active.Vars[name]; ok {
				metadata.Vars[name] = value
				found = true
			}
			if !found {
				writeErr(w, http.StatusBadRequest, "invalid_inherit", "active worker has no supported binding named "+name)
				return
			}
		}
		if metadata.Crons == nil {
			metadata.Crons = active.Crons
		}
		metadata.Consumers = active.Consumers
		if metadata.Assets != nil && metadata.AssetsToken == "" && active.AssetsSHA != "" {
			// Repeat deploys may omit assets.jwt when the content is unchanged.
			metadata.AssetsToken = active.AssetsSHA
		}
	} else if !errors.Is(err, control.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active_version_failed", err.Error())
		return
	} else if len(metadata.Inherit) > 0 {
		writeErr(w, http.StatusBadRequest, "invalid_inherit", "binding inheritance requires an active worker")
		return
	}

	if metadata.Assets != nil && metadata.AssetsToken == "" {
		writeErr(w, http.StatusBadRequest, "invalid_assets", "assets binding requires an asset upload session or an existing version's assets")
		return
	}
	req := deployReq{
		StageOnly: r.Method == http.MethodPost,
		Namespace: ns, Worker: worker, BundleSHA: sha,
		AssetsSHA: metadata.AssetsToken, Assets: metadata.Assets,
		Vars: metadata.Vars, Bindings: metadata.Bindings,
		CompatibilityDate:  metadata.CompatibilityDate,
		CompatibilityFlags: metadata.CompatibilityFlags,
		Crons:              metadata.Crons, Consumers: metadata.Consumers,
		Limits:     metadata.Limits,
		Migrations: metadata.Migrations,
		Containers: metadata.Containers,
	}
	body, _ := json.Marshal(req)
	inner := r.Clone(context.WithValue(r.Context(), cloudflareInheritedConsumersKey{}, true))
	inner.Method = http.MethodPost
	inner.URL.Path = "/v1/control/deploy"
	inner.URL.RawPath = ""
	inner.URL.RawQuery = ""
	inner.Body = io.NopCloser(bytes.NewReader(body))
	inner.ContentLength = int64(len(body))
	inner.Header.Set("content-type", "application/json")
	recorder := httptest.NewRecorder()
	if p, ok := principalFrom(r.Context()); ok {
		inner = withPrincipal(inner, p)
	}
	s.handleControlDeploy(recorder, inner)
	if recorder.Code < 200 || recorder.Code >= 300 {
		for k, values := range recorder.Header() {
			for _, value := range values {
				w.Header().Add(k, value)
			}
		}
		w.WriteHeader(recorder.Code)
		_, _ = w.Write(recorder.Body.Bytes())
		return
	}
	var version control.Version
	if err := json.Unmarshal(recorder.Body.Bytes(), &version); err != nil {
		writeErr(w, http.StatusInternalServerError, "deploy_response_invalid", err.Error())
		return
	}
	if req.StageOnly {
		cloudflareResult(w, map[string]any{"id": strconv.Itoa(version.Number), "number": version.Number, "metadata": map[string]any{"has_preview": false}, "resources": map[string]any{"script": map[string]any{"etag": version.BundleSHA}}})
		return
	}
	active, ok, err := s.Control.WorkerEnv(r.Context(), ns, worker)
	if err != nil || !ok || active.Version != version.Number || active.BundleSHA != version.BundleSHA {
		writeErr(w, http.StatusInternalServerError, "deployment_readback_failed", "active worker version differs from committed deployment")
		return
	}
	events, err := s.Control.DeploymentEvents(r.Context(), ns, worker, 1)
	if err != nil || len(events) == 0 || events[0].Version != version.Number {
		writeErr(w, http.StatusInternalServerError, "deployment_readback_failed", "committed deployment event is unavailable")
		return
	}
	// Wrangler unwraps the Cloudflare API envelope and needs a stable version
	// identifier for its publish output.
	writeJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"result": map[string]any{
			"id":         strconv.Itoa(version.Number),
			"version_id": strconv.Itoa(version.Number),
			// Wrangler's legacy deploy path reads result.deployment_id and runs it
			// through parseNonHyphenedUuid. CellHive version numbers are integers,
			// so expose a deterministic UUID-shaped deployment id for the CLI
			// output while version_id remains the numeric platform version.
			"deployment_id":   cloudflareLegacyDeploymentID(version.Number),
			"etag":            version.BundleSHA,
			"number":          version.Number,
			"startup_time_ms": 0,
			"has_preview":     false,
			"metadata":        map[string]any{"has_preview": false},
			"resources":       map[string]any{"script": map[string]any{"etag": version.BundleSHA}},
		},
	})
}

type cloudflareWorkerMetadata struct {
	Containers         []control.ContainerConfig
	Inherit            []string
	Vars               map[string]string
	Bindings           []control.Binding
	CompatibilityDate  string
	CompatibilityFlags []string
	Crons              []string
	Consumers          []control.Consumer
	Migrations         []map[string]any
	Limits             *control.WorkerLimits
	MainModule         string
	AssetsJWT          string
	AssetsToken        string
	Assets             *control.AssetsConfig
}

// decodeCloudflareMigrations accepts both the legacy array shape and the
// current Wrangler shape {new_tag, steps:[{new_classes,...}]}.
func decodeCloudflareMigrations(raw json.RawMessage) ([]map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		var out []map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
		return out, nil
	}
	var obj struct {
		NewTag string           `json:"new_tag"`
		Steps  []map[string]any `json:"steps"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(obj.Steps))
	for _, step := range obj.Steps {
		entry := map[string]any{"tag": obj.NewTag}
		for k, v := range step {
			entry[k] = v
		}
		out = append(out, entry)
	}
	return out, nil
}

func parseCloudflareWorkerMultipart(r *http.Request) (cloudflareWorkerMetadata, []byte, error) {
	var out cloudflareWorkerMetadata
	out.Vars = map[string]string{}
	parts, err := r.MultipartReader()
	if err != nil {
		return out, nil, err
	}
	modules := map[string]string{}
	remaining := int64(maxArtifactBytes)
	for {
		part, err := parts.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return out, nil, err
		}
		data, err := io.ReadAll(io.LimitReader(part, remaining+1))
		if err != nil {
			return out, nil, err
		}
		remaining -= int64(len(data))
		if remaining < 0 {
			return out, nil, cfErr("payload_too_large", "artifact exceeds %d bytes", maxArtifactBytes)
		}
		name := part.FormName()
		if name == "metadata" {
			if err := decodeCloudflareMetadata(data, &out); err != nil {
				return out, nil, err
			}
			continue
		}
		// multipart.Part.FileName strips directories. Wrangler's module paths
		// are relative specifiers and must retain their original directories.
		_, disposition, _ := mime.ParseMediaType(part.Header.Get("Content-Disposition"))
		if filename := disposition["filename"]; filename != "" {
			mediaType, _, _ := mime.ParseMediaType(part.Header.Get("Content-Type"))
			if mediaType == "application/source-map" {
				continue
			}
			if !validCloudflareModulePath(filename) {
				return out, nil, cfErr("invalid_module", "invalid module path %q", filename)
			}
			if _, exists := modules[filename]; exists {
				return out, nil, cfErr("invalid_module", "duplicate module path %q", filename)
			}
			modules[filename] = string(data)
		}
	}
	main := out.MainModule
	if main == "" {
		for _, name := range []string{"worker.js", "index.js"} {
			if len(modules[name]) > 0 {
				main = name
				break
			}
		}
	}
	if len(modules[main]) == 0 || len(modules) == 1 {
		return out, []byte(modules[main]), nil
	}
	for name := range modules {
		if ext := path.Ext(name); ext != ".js" && ext != ".mjs" {
			return out, nil, cfErr("unsupported_module", "multipart module %q is not JavaScript ESM", name)
		}
	}
	data, err := json.Marshal(struct {
		Main    string            `json:"main"`
		Modules map[string]string `json:"modules"`
	}{main, modules})
	if err != nil {
		return out, nil, err
	}
	const prefix = "// cellhive multipart bundle v1\n"
	if len(data)+len(prefix) > maxArtifactBytes {
		return out, nil, cfErr("payload_too_large", "artifact exceeds %d bytes", maxArtifactBytes)
	}
	return out, append([]byte(prefix), data...), nil
}

func validCloudflareModulePath(name string) bool {
	return name != "." && name != ".." && path.Clean(name) == name &&
		!strings.HasPrefix(name, "/") && !strings.HasPrefix(name, "../") && !strings.ContainsAny(name, "\\:\x00\r\n")
}

// decodeRunWorkerFirst accepts Wrangler's bool | string[] form.
func decodeRunWorkerFirst(raw json.RawMessage) (bool, []string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return false, nil, nil
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err == nil {
		return b, nil, nil
	}
	var paths []string
	if err := json.Unmarshal(raw, &paths); err != nil {
		return false, nil, fmt.Errorf("assets.config.run_worker_first must be a boolean or an array of paths")
	}
	if len(paths) > 100 {
		return false, nil, fmt.Errorf("assets.config.run_worker_first: at most 100 patterns are supported")
	}
	return false, paths, nil
}

func decodeCloudflareMetadata(data []byte, out *cloudflareWorkerMetadata) error {
	var raw struct {
		MainModule         string                                    `json:"main_module"`
		CompatibilityDate  string                                    `json:"compatibility_date"`
		CompatibilityFlags []string                                  `json:"compatibility_flags"`
		Bindings           []map[string]any                          `json:"bindings"`
		Migrations         json.RawMessage                           `json:"migrations"`
		Containers         []control.ContainerConfig                 `json:"containers"`
		Exports            map[string]struct{ Type, Storage string } `json:"exports"`
		Limits             struct {
			CpuMs       *int `json:"cpu_ms"`
			CpuMsNative *int `json:"cpuMs"`
			SubRequests *int `json:"subrequests"`
		} `json:"limits"`
		Assets struct {
			JWT    string `json:"jwt"`
			Config struct {
				Binding          string          `json:"binding"`
				NotFoundHandling string          `json:"not_found_handling"`
				HTMLHandling     string          `json:"html_handling"`
				RunWorkerFirst   json.RawMessage `json:"run_worker_first"`
			} `json:"config"`
		} `json:"assets"`
		Triggers struct {
			Crons []string `json:"crons"`
		} `json:"triggers"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return cfErr("invalid_metadata", "invalid metadata: %v", err)
	}
	for _, container := range raw.Containers {
		if !cfContainerName.MatchString(container.Name) {
			return cfErr("invalid_container", "invalid managed container name")
		}
		export := raw.Exports[container.ClassName]
		if export.Type != "durable-object" || export.Storage != "sqlite" {
			return cfErr("unsupported_binding", "containers require a SQLite Durable Object export")
		}
	}
	out.Containers = raw.Containers
	out.MainModule, out.CompatibilityDate, out.CompatibilityFlags = raw.MainModule, raw.CompatibilityDate, raw.CompatibilityFlags
	if raw.Limits.CpuMs != nil && raw.Limits.CpuMsNative != nil && *raw.Limits.CpuMs != *raw.Limits.CpuMsNative {
		return cfErr("invalid_metadata", "limits.cpu_ms and limits.cpuMs disagree")
	}
	cpu := raw.Limits.CpuMs
	if cpu == nil {
		cpu = raw.Limits.CpuMsNative
	}
	if cpu != nil && *cpu <= 0 {
		return cfErr("invalid_metadata", "limits.cpu_ms must be positive")
	}
	if raw.Limits.SubRequests != nil && *raw.Limits.SubRequests <= 0 {
		return cfErr("invalid_metadata", "limits.subrequests must be positive")
	}
	if cpu != nil || raw.Limits.SubRequests != nil {
		out.Limits = &control.WorkerLimits{CpuMs: cpu, SubRequests: raw.Limits.SubRequests}
	}
	migrations, err := decodeCloudflareMigrations(raw.Migrations)
	if err != nil {
		return cfErr("invalid_metadata", "%v", err)
	}
	out.Migrations, out.Crons = migrations, raw.Triggers.Crons
	if raw.Assets.JWT != "" || raw.Assets.Config.Binding != "" || raw.Assets.Config.NotFoundHandling != "" ||
		raw.Assets.Config.HTMLHandling != "" || len(raw.Assets.Config.RunWorkerFirst) > 0 {
		runWorkerFirst, runWorkerFirstPaths, err := decodeRunWorkerFirst(raw.Assets.Config.RunWorkerFirst)
		if err != nil {
			return cfErr("invalid_metadata", "%v", err)
		}
		out.AssetsJWT = raw.Assets.JWT
		out.Assets = &control.AssetsConfig{
			Binding: raw.Assets.Config.Binding, NotFoundHandling: raw.Assets.Config.NotFoundHandling,
			HTMLHandling: raw.Assets.Config.HTMLHandling, RunWorkerFirst: runWorkerFirst,
			RunWorkerFirstPaths: runWorkerFirstPaths, AssetsOnly: raw.MainModule == "",
		}
	}
	for _, b := range raw.Bindings {
		name, typ := stringValue(b["name"]), stringValue(b["type"])
		switch typ {
		case "inherit":
			if name == "" {
				return cfErr("invalid_binding", "inherited binding name is required")
			}
			out.Inherit = append(out.Inherit, name)
		case "ai", "images":
			out.Bindings = append(out.Bindings, control.Binding{Type: typ, Name: name})
		case "hyperdrive":
			out.Bindings = append(out.Bindings, control.Binding{Type: "hyperdrive", Name: name, ID: stringValue(b["id"])})
		case "vectorize":
			out.Bindings = append(out.Bindings, control.Binding{Type: "vectorize", Name: name, ResolveByName: true, ID: stringValue(b["index_name"])})
		case "plain_text":
			out.Vars[name] = stringValue(b["text"])
		case "kv_namespace":
			out.Bindings = append(out.Bindings, control.Binding{Type: "kv", Name: name, ID: stringValue(b["namespace_id"])})
		case "d1":
			id, legacyID := stringValue(b["database_id"]), stringValue(b["id"])
			if id == "" {
				id = legacyID
			} else if legacyID != "" && legacyID != id {
				return cfErr("invalid_binding", "D1 binding %q has conflicting database IDs", name)
			}
			out.Bindings = append(out.Bindings, control.Binding{Type: "d1", Name: name, ID: id})
		case "r2_bucket":
			out.Bindings = append(out.Bindings, control.Binding{Type: "r2", Name: name, ResolveByName: true, ID: stringValue(b["bucket_name"])})
		case "queue":
			out.Bindings = append(out.Bindings, control.Binding{Type: "queue", Name: name, ResolveByName: true, ID: stringValue(b["queue_name"])})
		case "durable_object_namespace", "do":
			class := stringValue(b["class_name"])
			if class == "" {
				class = name
			}
			out.Bindings = append(out.Bindings, control.Binding{Type: "do", Name: name, ID: class})
		case "service":
			out.Bindings = append(out.Bindings, control.Binding{Type: "service", Name: name, ID: stringValue(b["service"]), Entrypoint: stringValue(b["entrypoint"])})
		case "workflow":
			out.Bindings = append(out.Bindings, control.Binding{Type: "workflow", Name: name, ResolveByName: true, ID: stringValue(b["workflow_name"]), ClassName: stringValue(b["class_name"])})
		case "assets":
			if out.Assets == nil {
				return cfErr("invalid_binding", "assets binding %q requires assets config", name)
			}
			switch {
			case out.Assets.Binding == "":
				// Wrangler 4.133 may put the only binding name in bindings and
				// omit assets.config.binding in metadata. Adopt it; control will
				// inject the binding with AssetsSHA.
				out.Assets.Binding = name
			case name != out.Assets.Binding:
				return cfErr("invalid_binding", "assets binding %q does not match assets.config.binding %q", name, out.Assets.Binding)
			}
			// control injects the assets binding with AssetsSHA; appending here
			// would suppress that injection and leave the binding id empty.
		default:
			return cfErr("unsupported_binding", "unsupported binding type %q for %q", typ, name)
		}
	}
	return nil
}

func stringValue(v any) string {
	s, _ := v.(string)
	return s
}

func cloudflareResult(w http.ResponseWriter, result any) {
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "result": result})
}

func (s *Server) handleCloudflareWorkerSecretPut(w http.ResponseWriter, r *http.Request) {
	ns, worker := r.PathValue("account_id"), r.PathValue("script_name")
	var in struct{ Name, Text, Type string }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || in.Name == "" || in.Type != "secret_text" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "name and secret_text type are required")
		return
	}
	body, _ := json.Marshal(secretPutReq{Namespace: ns, Worker: worker, Key: in.Name, Value: base64.StdEncoding.EncodeToString([]byte(in.Text))})
	req := r.Clone(r.Context())
	req.Method = http.MethodPost
	req.URL.Path = "/v1/control/secret"
	req.URL.RawPath = ""
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, req)
	if cloudflareBridgeError(w, rec, nil) {
		return
	}
	cloudflareResult(w, map[string]any{"name": in.Name})
}

func (s *Server) handleCloudflareWorkerSecrets(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	metas, err := s.Control.ListSecrets(r.Context(), r.PathValue("account_id"), r.PathValue("script_name"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "secret_list_failed", err.Error())
		return
	}
	out := make([]map[string]string, 0, len(metas))
	for _, m := range metas {
		out = append(out, map[string]string{"name": m.Key, "type": "secret_text"})
	}
	cloudflareResult(w, out)
}

func (s *Server) handleCloudflareWorkerSecretDelete(w http.ResponseWriter, r *http.Request) {
	ns, worker, key := r.PathValue("account_id"), r.PathValue("script_name"), r.PathValue("secret_name")
	req := r.Clone(r.Context())
	req.Method = http.MethodDelete
	req.URL.Path = "/v1/control/secret"
	req.URL.RawPath = ""
	req.URL.RawQuery = url.Values{"namespace": {ns}, "worker": {worker}, "key": {key}}.Encode()
	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, req)
	if cloudflareBridgeError(w, rec, nil) {
		return
	}
	cloudflareResult(w, nil)
}

type cloudflareRoute struct{ ID, Pattern, Script string }

func (s *Server) handleCloudflareRoutes(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	p, err := s.projectionCached(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "routes_failed", err.Error())
		return
	}
	ns := r.PathValue("account_id")
	out := []cloudflareRoute{}
	for _, app := range p.Apps {
		if app.Namespace != ns {
			continue
		}
		for _, rt := range app.Routes {
			out = append(out, cloudflareRoute{ID: rt.Host, Pattern: rt.Host + rt.Path, Script: rt.Worker})
		}
	}
	cloudflareResult(w, out)
}

func (s *Server) handleCloudflareRoutePut(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	ns := r.PathValue("account_id")
	var in struct{ Pattern, Script string }
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	if in.Pattern == "" || in.Script == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "pattern and script are required")
		return
	}
	u, err := url.Parse(in.Pattern)
	if err != nil || u.Host == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "pattern must be an absolute URL")
		return
	}
	// Cloudflare routes implicitly own the hostname. CellHive keeps host
	// registration explicit internally, so the compatibility adapter performs
	// the idempotent registration before writing the route.
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		_, err := s.Control.PutCustomHost(r.Context(), ns, u.Host, "wrangler")
		return err
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "route_host_failed", err.Error())
		return
	}
	path := u.EscapedPath()
	// Cloudflare route patterns are host/path globs. CellHive routes are mount
	// prefixes, so normalize the common trailing /* to the mount path.
	if path == "" || path == "/*" || path == "*" {
		path = "/"
	} else if strings.HasSuffix(path, "/*") {
		path = strings.TrimSuffix(path, "/*")
		if path == "" {
			path = "/"
		}
	}
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		return s.Control.PutRoute(r.Context(), ns, control.Route{Host: u.Host, Path: path, Worker: in.Script}, "wrangler")
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "route_put_failed", err.Error())
		return
	}
	cloudflareResult(w, cloudflareRoute{ID: u.Host, Pattern: in.Pattern, Script: in.Script})
}

func (s *Server) handleCloudflareRouteDelete(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	id, _ := url.PathUnescape(r.PathValue("route_id"))
	if id == "" {
		id = r.URL.Query().Get("id")
	}
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		return s.Control.DeleteRoute(r.Context(), r.PathValue("account_id"), id, nil, "wrangler")
	}); err != nil {
		writeErr(w, http.StatusNotFound, "route_delete_failed", err.Error())
		return
	}
	cloudflareResult(w, nil)
}

type cloudflareInheritedConsumersKey struct{}

func (s *Server) cloudflareResource(ctx context.Context, ns, kind, name string) (control.Resource, error) {
	if s.Control == nil {
		return control.Resource{}, control.ErrNotFound
	}
	if control.CellResourceKind(kind) {
		return s.Control.CreateCellResource(ctx, ns, kind, name, nil, "wrangler")
	}
	return s.Control.CreateResource(ctx, ns, kind, name, defaultResourceScope(ns, kind, name), "wrangler")
}

// cloudflareResourceCreate registers a Cloudflare resource on the control-cell
// owner. Body-bearing callers forward the whole request to that owner before
// decoding (see the handleCloudflare*Create wrappers), so this write is
// authoritative; a follower's local control replica must never be mutated.
func (s *Server) cloudflareResourceCreate(w http.ResponseWriter, r *http.Request, kind string, name string) {
	ns := r.PathValue("account_id")
	if name == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "resource name is required")
		return
	}
	// Wrangler's account model creates the namespace idempotently on first use.
	// Both writes carry control-cell capture proof before the client sees 200.
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		_, err := s.Control.CreateApp(r.Context(), ns, "wrangler")
		return err
	}); err != nil && !strings.Contains(err.Error(), "already exists") {
		writeErr(w, http.StatusBadRequest, "account_create_failed", err.Error())
		return
	}
	var res control.Resource
	if err := s.capturedWrite(r.Context(), control.Scope(), func() error {
		var err error
		res, err = s.cloudflareResource(r.Context(), ns, kind, name)
		return err
	}); err != nil {
		writeErr(w, http.StatusBadRequest, "resource_create_failed", err.Error())
		return
	}
	s.invalidateBindings(ns)
	switch kind {
	case "kv":
		cloudflareResult(w, map[string]any{"id": res.ID, "title": res.Name})
	case "d1":
		cloudflareResult(w, map[string]any{"uuid": res.ID, "name": res.Name, "version": "production"})
	case "r2":
		cloudflareResult(w, map[string]any{"name": res.Name, "creation_date": time.Now().UTC().Format(time.RFC3339)})
	case "queue":
		cloudflareResult(w, map[string]any{"queue_id": res.ID, "queue_name": res.Name, "created_on": time.Now().UTC().Format(time.RFC3339), "modified_on": time.Now().UTC().Format(time.RFC3339)})
	default:
		cloudflareResult(w, res)
	}
}

func (s *Server) handleCloudflareKVCreate(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var in struct {
		Title string `json:"title"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	s.cloudflareResourceCreate(w, r, "kv", in.Title)
}
func (s *Server) handleCloudflareD1Create(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var in struct {
		Name string `json:"name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	s.cloudflareResourceCreate(w, r, "d1", in.Name)
}
func (s *Server) handleCloudflareR2Create(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var in struct {
		Name string `json:"name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	s.cloudflareResourceCreate(w, r, "r2", in.Name)
}
func (s *Server) handleCloudflareQueueCreate(w http.ResponseWriter, r *http.Request) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	var in struct {
		Name      string `json:"name"`
		QueueName string `json:"queue_name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	name := in.Name
	if name == "" {
		name = in.QueueName
	}
	s.cloudflareResourceCreate(w, r, "queue", name)
}

func (s *Server) cloudflareResourceList(w http.ResponseWriter, r *http.Request, kind string, shape func(control.ResourceRef) any) {
	// The registry is one control cell: list it on the current owner instead of
	// the receiving replica's possibly stale local copy (ADR-209/228/229).
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	items, err := s.Control.Resources(r.Context(), r.PathValue("account_id"), kind)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resources_failed", err.Error())
		return
	}
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, shape(item))
	}
	cloudflareResult(w, out)
}
func (s *Server) handleCloudflareKVList(w http.ResponseWriter, r *http.Request) {
	s.cloudflareResourceList(w, r, "kv", func(x control.ResourceRef) any { return map[string]any{"id": x.ID, "title": x.Name} })
}
func (s *Server) handleCloudflareD1List(w http.ResponseWriter, r *http.Request) {
	s.cloudflareResourceList(w, r, "d1", func(x control.ResourceRef) any {
		return map[string]any{"uuid": x.ID, "name": x.Name, "version": "production"}
	})
}
func (s *Server) handleCloudflareR2List(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	items, err := s.Control.Resources(r.Context(), r.PathValue("account_id"), "r2")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resources_failed", err.Error())
		return
	}
	out := make([]any, 0, len(items))
	for _, x := range items {
		out = append(out, map[string]any{"name": x.Name, "creation_date": time.Now().UTC().Format(time.RFC3339)})
	}
	cloudflareResult(w, map[string]any{"buckets": out})
}
func (s *Server) handleCloudflareQueueList(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	items, err := s.Control.Resources(r.Context(), r.PathValue("account_id"), "queue")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resources_failed", err.Error())
		return
	}
	var targets []control.QueueTarget
	if p, perr := s.projectionCached(r.Context()); perr == nil {
		targets = p.QueueTargets()
	}
	ns := r.PathValue("account_id")
	out := make([]any, 0, len(items))
	for _, item := range items {
		q := cloudflareQueueResultFromTargets(ns, item.ID, targets)
		q["queue_name"] = item.Name
		out = append(out, q)
	}
	cloudflareResult(w, out)
}
func (s *Server) handleCloudflareResourceDelete(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ns, name := r.PathValue("account_id"), r.PathValue("resource_id")
		query := url.Values{"namespace": {ns}, "name": {name}, "force": {"1"}}
		if kind == "d1" || kind == "kv" || kind == "queue" {
			query.Set("resource_id", name)
		}
		rec := s.cloudflareAdminBridge(r, http.MethodDelete, "/v1/"+kind+"/resources", query, nil)
		if cloudflareBridgeError(w, rec, nil) {
			return
		}
		cloudflareResult(w, nil)
	}
}

func (s *Server) handleCloudflareD1Get(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if !s.requireControl(w) {
		return
	}
	rsc, err := s.Control.D1ResourceByID(r.Context(), r.PathValue("account_id"), r.PathValue("resource_id"))
	if errors.Is(err, control.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not_found", err.Error())
		return
	}
	if err != nil {
		writeErr(w, http.StatusServiceUnavailable, "resource_lookup_failed", err.Error())
		return
	}
	cloudflareResult(w, map[string]any{"uuid": rsc.ID, "name": rsc.Name, "version": "production"})
}
func (s *Server) handleCloudflareR2Get(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("resource_id")
	if _, err := s.BackgroundControl().ResourceByName(r.Context(), r.PathValue("account_id"), "r2", name); err != nil {
		writeCloudflareRegistryError(w, err, http.StatusNotFound, "not_found")
		return
	}
	cloudflareResult(w, map[string]any{"name": name, "creation_date": time.Now().UTC().Format(time.RFC3339)})
}
func (s *Server) handleCloudflareQueueGet(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	name := r.PathValue("resource_id")
	if err := s.requireCloudflareResource(r.Context(), r.PathValue("account_id"), "queue", name); err != nil {
		writeCloudflareRegistryError(w, err, http.StatusNotFound, "not_found")
		return
	}
	q := s.cloudflareQueueResult(r, name)
	if resource, err := s.Control.ResourceByID(r.Context(), r.PathValue("account_id"), "queue", name); err == nil {
		q["queue_name"] = resource.Name
	}
	cloudflareResult(w, q)
}

func (s *Server) cloudflareQueueResult(r *http.Request, queue string) map[string]any {
	var targets []control.QueueTarget
	if p, err := s.projectionCached(r.Context()); err == nil {
		targets = p.QueueTargets()
	}
	return cloudflareQueueResultFromTargets(r.PathValue("account_id"), queue, targets)
}

func cloudflareQueueResultFromTargets(ns, queue string, targets []control.QueueTarget) map[string]any {
	out := map[string]any{"queue_id": queue, "queue_name": queue, "consumers": []any{}}
	items := make([]any, 0)
	for _, target := range targets {
		if target.Namespace != ns || target.Queue != queue {
			continue
		}
		items = append(items, map[string]any{
			"consumer_id": target.Worker,
			"type":        "worker", "script": target.Worker,
			"settings":          map[string]any{"batch_size": target.Consumer.MaxBatchSize, "max_retries": effectiveQueueRetries(target.Consumer.MaxRetries), "max_concurrency": target.Consumer.MaxConcurrency, "max_wait_time_ms": target.Consumer.MaxBatchTimeoutSeconds * 1000, "retry_delay": target.Consumer.RetryDelaySeconds},
			"dead_letter_queue": target.Consumer.DeadLetterQueue,
		})
	}
	if len(items) > 0 {
		out["consumers"] = items
	}
	return out
}

type cloudflareQueueConsumerRequest struct {
	Type            string `json:"type"`
	ScriptName      string `json:"script_name"`
	DeadLetterQueue string `json:"dead_letter_queue"`
	Settings        struct {
		BatchSize      int  `json:"batch_size"`
		MaxRetries     *int `json:"max_retries"`
		MaxConcurrency int  `json:"max_concurrency"`
		MaxWaitTimeMs  *int `json:"max_wait_time_ms"`
		RetryDelay     int  `json:"retry_delay"`
	} `json:"settings"`
}

func effectiveQueueRetries(configured int) int {
	if configured > 0 {
		return configured
	}
	return 3
}

func (s *Server) cloudflareQueueConsumerApply(w http.ResponseWriter, r *http.Request, remove bool) {
	if s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	ns, queue := r.PathValue("account_id"), r.PathValue("resource_id")
	if _, err := s.Control.ResourceByID(r.Context(), ns, "queue", queue); err != nil {
		writeErr(w, 404, "queue_not_found", "queue does not exist")
		return
	}
	var in cloudflareQueueConsumerRequest
	if !remove {
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || in.Type != "worker" || in.ScriptName == "" {
			writeErr(w, http.StatusBadRequest, "invalid_consumer", "type=worker and script_name are required")
			return
		}
	} else {
		in.ScriptName = r.PathValue("consumer_id")
	}
	if !remove {
		if in.Settings.BatchSize < 0 || in.Settings.BatchSize > 100 || in.Settings.MaxConcurrency < 0 || in.Settings.MaxConcurrency > queuepkg.MaxConsumerConcurrency || in.Settings.RetryDelay < 0 || (in.Settings.MaxRetries != nil && *in.Settings.MaxRetries <= 0) || (in.Settings.MaxWaitTimeMs != nil && (*in.Settings.MaxWaitTimeMs < 0 || *in.Settings.MaxWaitTimeMs > 60_000 || *in.Settings.MaxWaitTimeMs%1000 != 0)) {
			writeErr(w, http.StatusBadRequest, "invalid_consumer", "invalid queue consumer settings")
			return
		}
		if id := r.PathValue("consumer_id"); id != "" && id != in.ScriptName {
			writeErr(w, http.StatusBadRequest, "consumer_mismatch", "consumer_id must match script_name")
			return
		}
	}
	if name := in.DeadLetterQueue; name != "" {
		dlq, err := s.Control.ResolveResourceRef(r.Context(), ns, "queue", name, false)
		if err != nil {
			writeErr(w, 400, "queue_not_found", "dead-letter queue does not exist")
			return
		}
		in.DeadLetterQueue = dlq.ID
	}
	var nv control.Version
	err := s.capturedWrite(r.Context(), control.ScopeFor(ns), func() error {
		v, err := s.activeCloudflareVersionForWorker(r.Context(), ns, in.ScriptName)
		if err != nil {
			return err
		}
		consumers := make([]control.Consumer, 0, len(v.Consumers)+1)
		found := false
		for _, c := range v.Consumers {
			if c.Queue == queue {
				found = true
				continue
			}
			consumers = append(consumers, c)
		}
		if remove && !found {
			return control.ErrNotFound
		}
		if !remove {
			maxRetries := 3
			if in.Settings.MaxRetries != nil {
				maxRetries = *in.Settings.MaxRetries
			}
			batchTimeout := 5
			if in.Settings.MaxWaitTimeMs != nil {
				batchTimeout = *in.Settings.MaxWaitTimeMs / 1000
			}
			consumers = append(consumers, control.Consumer{Queue: queue, DeadLetterQueue: in.DeadLetterQueue, MaxBatchSize: in.Settings.BatchSize, MaxRetries: maxRetries, MaxConcurrency: in.Settings.MaxConcurrency, MaxBatchTimeoutSeconds: batchTimeout, RetryDelaySeconds: in.Settings.RetryDelay})
		}
		nv, err = s.Control.Deploy(r.Context(), ns, in.ScriptName, control.DeploySpec{BundleSHA: v.BundleSHA, Bindings: v.Bindings, Vars: v.Vars, Consumers: consumers, Crons: v.Crons, AssetsSHA: v.AssetsSHA, Assets: v.Assets, CompatDate: v.CompatDate, CompatFlags: v.CompatFlags, Limits: v.Limits, SessionPolicy: v.SessionPolicy}, "wrangler-queue-consumer")
		return err
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, "consumer_update_failed", err.Error())
		return
	}
	s.invalidateBindings(ns)
	cloudflareResult(w, map[string]any{"consumer_id": in.ScriptName, "type": "worker", "script": in.ScriptName, "queue_name": queue, "version": nv.Number})
}

func (s *Server) activeCloudflareVersionForWorker(ctx context.Context, ns, worker string) (control.Version, error) {
	p, err := s.projectionStrict(ctx)
	if err != nil {
		return control.Version{}, err
	}
	for _, app := range p.Apps {
		if app.Namespace == ns {
			for _, wk := range app.Workers {
				if wk.Worker == worker {
					return wk.Version, nil
				}
			}
		}
	}
	return control.Version{}, control.ErrNotFound
}

func (s *Server) handleCloudflareQueueConsumerCreate(w http.ResponseWriter, r *http.Request) {
	s.cloudflareQueueConsumerApply(w, r, false)
}
func (s *Server) handleCloudflareQueueConsumerUpdate(w http.ResponseWriter, r *http.Request) {
	s.cloudflareQueueConsumerApply(w, r, false)
}
func (s *Server) handleCloudflareQueueConsumerDelete(w http.ResponseWriter, r *http.Request) {
	s.cloudflareQueueConsumerApply(w, r, true)
}
func (s *Server) handleCloudflareQueueConsumerList(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	q := s.cloudflareQueueResult(r, r.PathValue("resource_id"))
	cloudflareResult(w, q["consumers"])
}
func (s *Server) handleCloudflareQueueConsumerGet(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	q := s.cloudflareQueueResult(r, r.PathValue("resource_id"))
	for _, item := range q["consumers"].([]any) {
		if item.(map[string]any)["consumer_id"] == r.PathValue("consumer_id") {
			cloudflareResult(w, item)
			return
		}
	}
	writeErr(w, http.StatusNotFound, "consumer_not_found", "consumer does not exist")
}

func (s *Server) handleCloudflareQueuePurge(w http.ResponseWriter, r *http.Request) {
	if s.Queue == nil {
		writeErr(w, http.StatusServiceUnavailable, "queue_unavailable", "queue store is not configured")
		return
	}
	ns, name := r.PathValue("account_id"), r.PathValue("resource_id")
	if err := s.requireCloudflareResource(r.Context(), ns, "queue", name); err != nil {
		writeCloudflareRegistryError(w, err, http.StatusNotFound, "queue_not_found")
		return
	}
	sc := queuepkg.Scope(ns, name)
	if err := s.PrepareResourceAccess(r.Context(), sc); err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	if s.forwardOrClaim(w, r, sc, nil) {
		return
	}
	end, err := s.BeginResourceRequest(r.Context(), sc)
	if err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	defer end()
	if err := s.capturedWrite(r.Context(), queuepkg.Scope(ns, name), func() error { return s.Queue.Purge(r.Context(), ns, name) }); err != nil {
		writeErr(w, http.StatusBadRequest, "queue_purge_failed", err.Error())
		return
	}
	cloudflareResult(w, map[string]any{"queue_id": name, "status": "complete"})
}

func (s *Server) handleCloudflareQueuePurgeStatus(w http.ResponseWriter, r *http.Request) {
	cloudflareResult(w, map[string]any{"queue_id": r.PathValue("resource_id"), "status": "complete"})
}

func cloudflareUnsupported(w http.ResponseWriter, message string) {
	writeJSON(w, http.StatusNotImplemented, map[string]any{"success": false, "errors": []any{map[string]any{"code": 10000, "message": message}}, "messages": []any{}, "result": nil})
}
