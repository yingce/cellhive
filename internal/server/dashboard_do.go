package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"cellhive/internal/cell"
	"cellhive/internal/owner"
	"cellhive/internal/pitr"
)

// dashboardIndexedDOObjects lists the durable object index (ADR-108).
func (s *Server) dashboardIndexedDOObjects(ctx context.Context, namespace string) ([]doObjectEntry, string) {
	if !s.Cfg.DOObjectIndex {
		return nil, "disabled"
	}
	st := s.supervisorBlobs()
	if st == nil {
		return nil, "unavailable"
	}
	prefix := supervisorBlobPrefix + "do-objects/" + url.PathEscape(namespace) + "/"
	keys, err := st.ListPrefix(ctx, prefix)
	if err != nil && len(keys) == 0 {
		return nil, "unavailable"
	}
	status := "complete"
	if err != nil {
		status = "partial"
	}
	out := make([]doObjectEntry, 0, len(keys))
	for _, k := range keys {
		data, err := st.Get(ctx, k)
		var entry doObjectEntry
		if err != nil || json.Unmarshal(data, &entry) != nil || entry.Namespace == "" || entry.Worker == "" ||
			entry.Class == "" || entry.Name == "" || (namespace != "" && entry.Namespace != namespace) ||
			doObjectIndexKey(entry.Namespace, entry.Worker, entry.Class, entry.Shard, entry.Name) != k {
			status = "partial"
			continue
		}
		out = append(out, entry)
	}
	return out, status
}

func (s *Server) dashboardDOObjects(ctx context.Context, namespace string) ([]map[string]any, int, string) {
	all := []map[string]any{}
	type identity struct{ namespace, worker, class, shard, id string }
	seen := map[identity]int{}
	add := func(key identity, entry map[string]any) {
		pos, exists := seen[key]
		if !exists {
			seen[key] = len(all)
			all = append(all, entry)
		} else if entry["source"] == "runtime" && all[pos]["source"] == "index" {
			all[pos] = entry
		}
	}
	indexed, indexStatus := s.dashboardIndexedDOObjects(ctx, namespace)
	for _, e := range indexed {
		entry := map[string]any{"namespace": e.Namespace, "worker": e.Worker,
			"class": e.Class, "storage_class": e.Class, "shard": e.Shard, "name": e.Name, "source": "index"}
		if e.StorageID != "" {
			entry["storage_id"] = e.StorageID
		}
		add(identity{e.Namespace, e.Worker, e.Class, strconv.Itoa(e.Shard), e.Name}, entry)
	}
	client := s.ForwardClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	probe := *client
	probe.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	responded := 0
	for _, rt := range s.Cfg.DoRuntimes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, adminBaseURL(rt)+"/v1/do/objects", nil)
		if err != nil {
			continue
		}
		if err := s.setInternalAuthorization(req, "internal"); err != nil {
			continue
		}
		resp, err := probe.Do(req)
		if err != nil {
			continue
		}
		var out struct {
			Objects []map[string]any `json:"objects"`
		}
		if resp.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&out) == nil && out.Objects != nil {
			responded++
			for _, o := range out.Objects {
				ns, _ := o["namespace"].(string)
				if namespace != "" && ns != namespace {
					continue
				}
				worker, _ := o["worker"].(string)
				class, _ := o["storage_class"].(string)
				if class == "" {
					class, _ = o["class"].(string)
				}
				id, _ := o["id"].(string)
				if id == "" {
					id, _ = o["name"].(string)
				}
				if ns == "" || worker == "" || class == "" || id == "" {
					continue
				}
				if namespace != "" {
					o["source"] = "runtime"
				}
				add(identity{ns, worker, class, fmt.Sprint(o["shard"]), id}, o)
			}
		}
		resp.Body.Close()
	}
	return all, responded, indexStatus
}

// Resolve the active Worker and stable class alias independently of ordinary DO
// invocation. The caller can narrow the identity but cannot supply a storage ID.
func (s *Server) handleDashboardDOHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns, worker, id := q.Get("namespace"), q.Get("worker"), q.Get("id")
	class, alias := q.Get("class"), q.Get("storage_class")
	if ns == "" || worker == "" || id == "" || len(id) > 2048 || (class == "" && alias == "") {
		writeErr(w, 400, "bad_request", "namespace, worker, class or storage class, and object ID are required")
		return
	}
	if !s.authorizeNS(w, r, ns) || !s.requireControl(w) {
		return
	}
	view, ok, err := s.doWorkerFromOwner(r.Context(), ns, worker)
	if err != nil {
		writeErr(w, 503, "control_unavailable", err.Error())
		return
	}
	if !ok {
		writeErr(w, 404, "do_class_not_found", "Worker has no active version")
		return
	}
	var codeClass, match string
	for _, binding := range view.Bindings {
		if binding.Type != "do" {
			continue
		}
		code := binding.ID
		if code == "" {
			code = binding.Name
		}
		if slices.Contains(view.DeletedClasses, code) || (class != "" && class != code) {
			continue
		}
		storage := view.ClassStorage[code]
		if storage == "" {
			storage = code
		}
		if alias != "" && alias != storage {
			continue
		}
		if codeClass != "" && codeClass != code {
			writeErr(w, 409, "do_class_ambiguous", "select the exact active code class for this storage alias")
			return
		}
		codeClass, match = code, storage
	}
	if match == "" {
		writeErr(w, 404, "do_class_not_found", "class is not declared by the active Worker")
		return
	}
	storageID := view.StorageID
	if storageID == "" || (q.Get("storage_id") != "" && q.Get("storage_id") != storageID) {
		writeErr(w, 409, "do_history_identity_changed", "active Worker storage identity could not be confirmed")
		return
	}
	sc := cell.Scope{Namespace: ns, Class: match,
		ID: base64.RawURLEncoding.EncodeToString([]byte(storageID + "/" + match + "/" + match + "/" + id))}
	if _, _, err := cell.NativeDOIdentity(sc); err != nil {
		writeErr(w, 400, "bad_scope", "no valid native storage scope for this object")
		return
	}
	shard, err := s.doPITRShard(r.Context(), sc)
	expected := owner.DOScope(ns, worker, match, cell.DOShard(ns, worker, match, id))
	if err != nil || shard != expected {
		writeErr(w, 409, "do_history_identity_changed", "archive identity no longer matches the active Worker")
		return
	}
	if s.Bucket == nil {
		writeErr(w, 503, "pitr_unavailable", "archive bucket unavailable")
		return
	}
	archive := pitr.New(s.Bucket)
	if r.Method == http.MethodPost {
		s.exportDOPITR(w, r, sc, archive, 64<<20)
		return
	}
	servePITRLookup(w, r, dashboardPath+"do/history/", sc, archive)
}
