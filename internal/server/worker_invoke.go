package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"cellhive/internal/control"
	"golang.org/x/net/http/httpguts"
)

const workerInvokeBodyLimit = 1 << 20
const workerInvokeResponseLimit = 1 << 20

func (s *Server) handleWorkerInvokeCapability(w http.ResponseWriter, r *http.Request) {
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

type workerInvokeRequest struct {
	Version   int               `json:"version"`
	BundleSHA string            `json:"bundle_sha"`
	StorageID string            `json:"storage_id"`
	Method    string            `json:"method"`
	Path      string            `json:"path"`
	Headers   map[string]string `json:"headers,omitempty"`
	Body      []byte            `json:"body,omitempty"`
}

func invokeIdentity(value string, limit int) bool {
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

func (d workerInvokeRequest) valid() bool {
	switch d.Method {
	case "GET", "HEAD":
		if len(d.Body) != 0 {
			return false
		}
	case "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
	default:
		return false
	}
	if len(d.Path) > 8192 || !strings.HasPrefix(d.Path, "/") || strings.HasPrefix(d.Path, "//") ||
		strings.ContainsAny(d.Path, "\\#") {
		return false
	}
	if _, err := url.ParseRequestURI(d.Path); err != nil {
		return false
	}
	if len(d.Headers) > 64 {
		return false
	}
	names := make(map[string]bool, len(d.Headers))
	for name, value := range d.Headers {
		key := strings.ToLower(name)
		if !httpguts.ValidHeaderFieldName(name) || !httpguts.ValidHeaderFieldValue(value) || len(value) > 64<<10 ||
			key == "host" || key == "content-length" || strings.HasPrefix(key, "x-cellhive-") || isHopHeader(key) || names[key] {
			return false
		}
		names[key] = true
	}
	_, err := hex.DecodeString(d.BundleSHA)
	return d.Version > 0 && len(d.BundleSHA) == 64 && err == nil && invokeIdentity(d.StorageID, 256)
}

func (s *Server) handleWorkerInvoke(w http.ResponseWriter, r *http.Request) {
	ns, worker := r.URL.Query().Get("namespace"), r.URL.Query().Get("worker")
	if ns == "" || worker == "" {
		writeErr(w, 400, "bad_request", "namespace and worker are required")
		return
	}
	if !s.requireControl(w) {
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, workerInvokeBodyLimit))
	if err != nil {
		writeErr(w, 400, "bad_request", "invalid worker invocation body")
		return
	}
	var target workerInvokeRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&target) != nil || decoder.Decode(new(any)) != io.EOF || !target.valid() {
		writeErr(w, 400, "bad_request", "invalid worker invocation descriptor")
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
		"limits": view.Limits, "bindings": bindings, "vars": vars, "method": target.Method,
		"url": "http://worker.internal" + target.Path, "headers": target.Headers, "body": target.Body,
	})
	if err != nil {
		writeErr(w, 503, "worker_unavailable", "could not prepare the worker dispatch")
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
	req.GetBody = nil
	client := *s.forwardHTTPClient()
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	reply, err := client.Do(req)
	if err != nil {
		writeErr(w, 502, "worker_invocation_unknown", "worker dispatch did not return a response")
		return
	}
	defer reply.Body.Close()
	output, err := io.ReadAll(io.LimitReader(reply.Body, workerInvokeResponseLimit+1))
	if err != nil || len(output) > workerInvokeResponseLimit {
		writeErr(w, 502, "worker_invocation_unknown", "worker response could not be read within limits")
		return
	}
	writeJSON(w, 200, struct {
		Status      int    `json:"status"`
		ContentType string `json:"content_type,omitempty"`
		Body        []byte `json:"body"`
	}{reply.StatusCode, reply.Header.Get("content-type"), output})
}
