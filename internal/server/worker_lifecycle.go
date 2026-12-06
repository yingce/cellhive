package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"cellhive/internal/control"
)

const workerLifecycleBodyLimit = 96 << 10
const workerLifecycleReceiptLimit = 4 << 10

func (s *Server) handleWorkerLifecycleCapability(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("namespace") == "" {
		writeErr(w, 400, "bad_request", "namespace is required")
		return
	}
	if s.Control == nil || s.Cfg.DispatchURL == "" {
		writeErr(w, 503, "no_dispatch", "runtime dispatch is unavailable")
		return
	}
	writeJSON(w, 200, map[string]int{"protocol": 1})
}

type workerLifecycleRequest struct {
	Version   int    `json:"version"`
	BundleSHA string `json:"bundle_sha"`
	StorageID string `json:"storage_id"`
	Event     string `json:"event"`
	Context   string `json:"context"`
	RequestID string `json:"request_id"`
}

func lifecycleHeader(value string, limit int) bool {
	if len(value) == 0 || len(value) > limit {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 33 || value[i] > 126 {
			return false
		}
	}
	return true
}

func (d workerLifecycleRequest) valid() bool {
	switch d.Event {
	case "install", "upgrade", "configure", "uninstall", "purge":
	default:
		return false
	}
	_, err := hex.DecodeString(d.BundleSHA)
	return d.Version > 0 && len(d.BundleSHA) == 64 && err == nil &&
		lifecycleHeader(d.StorageID, 256) && lifecycleHeader(d.Context, 64<<10) && lifecycleHeader(d.RequestID, 256)
}

func (s *Server) handleWorkerLifecycle(w http.ResponseWriter, r *http.Request) {
	ns, worker := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, 400, "bad_request", "namespace and worker are required")
		return
	}
	if !s.requireControl(w) {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, workerLifecycleBodyLimit))
	if err != nil {
		writeErr(w, 400, "bad_request", "invalid lifecycle request body")
		return
	}
	var target workerLifecycleRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&target) != nil || decoder.Decode(new(any)) != io.EOF || !target.valid() {
		writeErr(w, 400, "bad_request", "invalid lifecycle dispatch descriptor")
		return
	}
	if s.forwardRead(w, r, control.ScopeFor(ns), body) {
		return
	}
	if s.Cfg.DispatchURL == "" {
		writeErr(w, 503, "no_dispatch", "runtime dispatch is unavailable")
		return
	}
	view, found, err := s.Control.ExecutableVersionEnv(r.Context(), ns, worker, target.Version, target.StorageID)
	if err != nil {
		writeErr(w, 503, "worker_unavailable", "worker version is unavailable")
		return
	}
	if !found || view.BundleSHA != target.BundleSHA {
		writeErr(w, 409, "worker_version_mismatch", "worker version does not match the invocation")
		return
	}
	bindings, vars := s.bindingSpecForView(r.Context(), view)
	if bindings == nil {
		writeErr(w, 503, "worker_secret_failed", "worker bindings or secrets are unavailable")
		return
	}
	payload, err := json.Marshal(map[string]any{
		"namespace": ns, "worker": worker, "version": view.Version, "bundle_sha": view.BundleSHA,
		"storage_id": view.StorageID, "compat_date": view.CompatDate, "compat_flags": view.CompatFlags,
		"limits": view.Limits, "bindings": bindings, "vars": vars, "method": http.MethodPost,
		"url":     "http://worker.internal/__plugin/lifecycle/" + target.Event,
		"headers": map[string]string{"x-vwork-plugin-context": target.Context, "x-request-id": target.RequestID},
	})
	if err != nil {
		writeErr(w, 503, "worker_unavailable", "could not prepare the lifecycle dispatch")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 28*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(s.Cfg.DispatchURL, "/")+"/v1/services/fetch", bytes.NewReader(payload))
	if err != nil || s.setInternalAuthorization(req, "dispatch") != nil {
		writeErr(w, 503, "no_dispatch", "could not authorize runtime dispatch")
		return
	}
	req.Header.Set("content-type", "application/json")
	client := *s.forwardHTTPClient()
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	reply, err := client.Do(req)
	if err != nil {
		writeErr(w, 502, "lifecycle_unknown", "lifecycle dispatch did not return a receipt")
		return
	}
	defer reply.Body.Close()
	if reply.StatusCode < 200 || reply.StatusCode >= 300 {
		writeErr(w, 502, "lifecycle_unknown", "lifecycle dispatch did not return a receipt")
		return
	}
	receipt, err := io.ReadAll(io.LimitReader(reply.Body, workerLifecycleReceiptLimit+1))
	if err != nil || len(receipt) > workerLifecycleReceiptLimit || !json.Valid(receipt) {
		writeErr(w, 502, "lifecycle_unknown", "invalid lifecycle receipt")
		return
	}
	w.Header().Set("content-type", "application/json")
	_, _ = w.Write(receipt)
}
