package server

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"cellhive/internal/control"
	"cellhive/internal/opensandbox"
)

type cloudflareContainerApp struct {
	ID        string                    `json:"id"`
	Name      string                    `json:"name"`
	Image     string                    `json:"image,omitempty"`
	Images    map[string]string         `json:"images"`
	Policy    string                    `json:"scheduling_policy"`
	DO        map[string]string         `json:"durable_objects"`
	CreatedAt string                    `json:"created_at"`
	UpdatedAt string                    `json:"updated_at"`
	Version   int                       `json:"version"`
	Instances int                       `json:"instances"`
	Health    map[string]map[string]int `json:"health"`
	legacyID  string
}

func (s *Server) managedContainerApps(ctx context.Context, ns string) ([]cloudflareContainerApp, error) {
	p, err := s.projectionStrict(ctx)
	if err != nil {
		return nil, err
	}
	out := []cloudflareContainerApp{}
	for _, namespace := range p.Apps {
		if namespace.Namespace != ns {
			continue
		}
		for _, worker := range namespace.Workers {
			for _, c := range worker.Version.Containers {
				if slices.Contains(worker.DeletedClasses, c.ClassName) {
					continue
				}
				class := worker.ClassStorage[c.ClassName]
				if class == "" {
					class = c.ClassName
				}
				id := opensandbox.ApplicationID(ns, worker.Worker, worker.Version.StorageID, class)
				when := time.UnixMilli(worker.Version.CreatedMs).UTC().Format(time.RFC3339Nano)
				name := c.Name
				if name == "" {
					name = worker.Worker + "-" + c.ClassName
				}
				out = append(out, cloudflareContainerApp{
					ID: id, Name: name, Images: c.Images, Policy: "durable_object",
					DO: map[string]string{"namespace_id": id}, CreatedAt: when, UpdatedAt: when, Version: worker.Active,
					Health:   map[string]map[string]int{"instances": {"active": 0, "starting": 0, "scheduling": 0, "failed": 0}},
					legacyID: base64.RawURLEncoding.EncodeToString([]byte(worker.Worker + "\x00" + worker.Version.StorageID + "\x00" + c.ClassName)),
				})
			}
		}
		break
	}
	return out, nil
}

func (s *Server) containerApplication(w http.ResponseWriter, r *http.Request) (cloudflareContainerApp, bool) {
	apps, err := s.managedContainerApps(r.Context(), r.PathValue("account_id"))
	if err != nil {
		writeErr(w, 503, "container_apps_unavailable", "container applications unavailable")
		return cloudflareContainerApp{}, false
	}
	id := r.PathValue("application_id")
	for _, app := range apps {
		if id == app.ID || id == app.legacyID {
			return app, true
		}
	}
	writeErr(w, 404, "application_not_found", "managed container application does not exist")
	return cloudflareContainerApp{}, false
}

func (s *Server) handleCloudflareContainerApplication(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	if app, ok := s.containerApplication(w, r); ok {
		if id := r.PathValue("application_id"); id == app.legacyID {
			app.ID = id
			app.DO["namespace_id"] = id
		}
		cloudflareResult(w, app)
	}
}

func (s *Server) handleCloudflareContainerApplications(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	page, size, ok := containerPagination(w, r)
	if !ok {
		return
	}
	ns := r.PathValue("account_id")
	apps, err := s.managedContainerApps(r.Context(), ns)
	if err != nil {
		writeErr(w, 503, "container_apps_unavailable", "container applications unavailable")
		return
	}
	start := min((page-1)*size, len(apps))
	end := min(start+size, len(apps))
	appsPage := apps[start:end]
	if len(appsPage) > 0 && s.Cfg.SandboxPrepareURL != "" {
		if err := s.countContainerInstances(r.Context(), ns, appsPage); err != nil {
			writeErr(w, 502, "container_instances_unavailable", "OpenSandbox instances unavailable")
			return
		}
	}
	containerPageResult(w, appsPage, page, size, end < len(apps))
}

func (s *Server) countContainerInstances(ctx context.Context, ns string, apps []cloudflareContainerApp) error {
	client, err := opensandbox.New(s.Cfg.SandboxPrepareURL, s.Cfg.SandboxPrepareKey)
	if err != nil {
		return err
	}
	selected := map[string]*cloudflareContainerApp{}
	for i := range apps {
		selected[apps[i].ID] = &apps[i]
	}
	for page := 1; page <= 1000; page++ {
		result, err := client.ListManaged(ctx, ns, "", page, 100)
		if err != nil {
			return err
		}
		for _, instance := range result.Items {
			app := selected[instance.Application()]
			if app == nil {
				continue
			}
			app.Instances++
			health := app.Health["instances"]
			switch strings.ToLower(instance.Status.State) {
			case "running":
				health["active"]++
			case "pending", "starting":
				health["starting"]++
			case "failed":
				health["failed"]++
			}
		}
		if !result.Pagination.HasNextPage {
			return nil
		}
	}
	return errors.New("OpenSandbox instance count exceeds page budget")
}

func (s *Server) handleCloudflareContainerInstances(w http.ResponseWriter, r *http.Request) {
	if s.forwardRead(w, r, control.Scope(), nil) {
		return
	}
	page, size, ok := containerPagination(w, r)
	if !ok {
		return
	}
	app, ok := s.containerApplication(w, r)
	if !ok {
		return
	}
	client, err := opensandbox.New(s.Cfg.SandboxPrepareURL, s.Cfg.SandboxPrepareKey)
	if err != nil {
		writeErr(w, 503, "container_instances_unavailable", "OpenSandbox management is not configured")
		return
	}
	result, err := client.ListManaged(r.Context(), r.PathValue("account_id"), app.ID, page, size)
	if err != nil {
		writeErr(w, 502, "container_instances_unavailable", "OpenSandbox instances unavailable")
		return
	}
	out := make([]map[string]any, 0, len(result.Items))
	for _, instance := range result.Items {
		state := strings.ToLower(instance.Status.State)
		switch state {
		case "pending", "starting":
			state = "placed"
		case "terminated":
			state = "stopped"
		}
		out = append(out, map[string]any{
			"id": instance.ID, "created_at": instance.CreatedAt,
			"current_placement": map[string]any{"status": map[string]string{"container_status": state}},
		})
	}
	containerPageResult(w, map[string]any{"instances": out}, page, size, result.Pagination.HasNextPage)
}

func containerPagination(w http.ResponseWriter, r *http.Request) (int, int, bool) {
	query := r.URL.Query()
	page, size := 1, 100
	var err error
	if value := query.Get("page_token"); value != "" {
		page, err = strconv.Atoi(value)
	}
	if err == nil && query.Get("per_page") != "" {
		size, err = strconv.Atoi(query.Get("per_page"))
	}
	if err != nil || page < 1 || page > 100000 || size < 1 || size > 200 {
		writeErr(w, 400, "invalid_pagination", "invalid page token or page size")
		return 0, 0, false
	}
	return page, size, true
}

func containerPageResult(w http.ResponseWriter, result any, page, size int, more bool) {
	info := map[string]any{"per_page": size}
	if page > 1 {
		info["page_token"] = strconv.Itoa(page)
	}
	if more {
		info["next_page_token"] = strconv.Itoa(page + 1)
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "result": result, "result_info": info})
}
