package server

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"cellhive/internal/control"
	"cellhive/internal/opensandbox"
)

var (
	localSandboxImage   = regexp.MustCompile(`^cellhive-sandbox:[a-f0-9]{64}$`)
	cfContainerName     = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,127}$`)
	cfRegistryNamespace = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*$`)
	cfRegistryDigest    = regexp.MustCompile(`^[a-z0-9]+(?:(?:[._/]|__|-+)[a-z0-9]+)*@sha256:[a-f0-9]{64}$`)
)

func (s *Server) registerCloudflareContainers(mux *http.ServeMux, prefix string) {
	base := prefix + "/accounts/{account_id}/containers"
	auth := s.cloudflareCFAuth
	mux.HandleFunc("GET "+base+"/me", auth(s.handleCloudflareContainersAccount))
	mux.HandleFunc("GET "+base+"/registries", auth(s.handleCloudflareContainerRegistries))
	mux.HandleFunc("POST "+base+"/registries/{domain}/credentials", auth(s.handleCloudflareRegistryCredentials))
	mux.HandleFunc("POST "+base+"/image-preparations", auth(s.handleCloudflarePrepareImage))
	mux.HandleFunc("GET "+base+"/applications/{application_id}", auth(s.handleCloudflareContainerApplication))
	mux.HandleFunc("GET "+base+"/dash/applications", auth(s.handleCloudflareContainerApplications))
	mux.HandleFunc("GET "+base+"/dash/applications/{application_id}/instances", auth(s.handleCloudflareContainerInstances))
}

func (s *Server) handleCloudflareContainersAccount(w http.ResponseWriter, r *http.Request) {
	ns := r.PathValue("account_id")
	if s.Cfg.SandboxRegistryHost == "" || !cfRegistryNamespace.MatchString(ns) {
		writeErr(w, http.StatusForbidden, "containers_not_configured", "managed container registry is unavailable")
		return
	}
	cloudflareResult(w, map[string]any{
		"external_account_id": ns,
		"limits":              map[string]int{"vcpu_per_deployment": 4, "memory_mib_per_deployment": 12288, "disk_mb_per_deployment": 20000},
	})
}

func (s *Server) handleCloudflareContainerRegistries(w http.ResponseWriter, r *http.Request) {
	ns := r.PathValue("account_id")
	registries := []map[string]any{}
	if s.Cfg.SandboxRegistryHost != "" && s.Cfg.SandboxRegistryPushFile != "" &&
		cfRegistryNamespace.MatchString(ns) {
		if _, err := s.sandboxRegistryCredential(ns); err == nil {
			registries = append(registries, map[string]any{
				"domain": s.Cfg.SandboxRegistryHost, "is_public": false,
			})
		}
	}
	cloudflareResult(w, registries)
}

func (s *Server) handleCloudflareRegistryCredentials(w http.ResponseWriter, r *http.Request) {
	ns := r.PathValue("account_id")
	if s.Cfg.SandboxRegistryHost == "" || s.Cfg.SandboxRegistryHost != r.PathValue("domain") ||
		!cfRegistryNamespace.MatchString(ns) || s.Cfg.SandboxRegistryPushFile == "" {
		writeErr(w, http.StatusForbidden, "registry_not_configured", "registry push credentials are unavailable")
		return
	}
	credential, err := s.sandboxRegistryCredential(ns)
	if err != nil {
		writeErr(w, http.StatusForbidden, "registry_credentials_unavailable", "namespace registry credential unavailable")
		return
	}
	var req struct {
		ExpirationMinutes int      `json:"expiration_minutes"`
		Permissions       []string `json:"permissions"`
	}
	if r.Body != nil && r.Body != http.NoBody && !decodeLimit(w, r, &req, 8<<10) {
		return
	}
	// Stock Wrangler asks for five minutes for image management and
	// fifteen minutes for its normal Docker login.
	minutes := req.ExpirationMinutes
	if minutes == 0 {
		minutes = 15
	}
	if minutes < 1 || minutes > 1440 {
		writeErr(w, 400, "invalid_registry_expiration", "expiration_minutes must be between 1 and 1440")
		return
	}
	if minutes == 5 && s.Cfg.SandboxRegistryUpstream == "" {
		writeErr(w, http.StatusNotImplemented, "registry_management_disabled", "managed image commands require a CellHive registry gateway")
		return
	}
	if s.Cfg.SandboxRegistryUpstream != "" {
		grant := registryManagementGrant{
			Namespace: ns,
			Pull:      slices.Contains(req.Permissions, "pull"),
			Push:      slices.Contains(req.Permissions, "push"),
		}
		if !grant.Pull && !grant.Push {
			writeErr(w, 400, "invalid_registry_permissions", "request pull or push permission")
			return
		}
		token, err := s.mintSandboxRegistryToken(grant, time.Duration(minutes)*time.Minute)
		if err != nil {
			writeErr(w, 503, "registry_credentials_unavailable", "cannot sign image management credential")
			return
		}
		credential = sandboxRegistryCredential{Username: "v1", Password: token}
	}
	w.Header().Set("Cache-Control", "no-store")
	cloudflareResult(w, credential)
}

func (s *Server) managedSandboxImage(ns, image string) bool {
	if s.Cfg.SandboxRegistryHost == "" || !cfRegistryNamespace.MatchString(ns) {
		return false
	}
	repo, ok := strings.CutPrefix(image, s.Cfg.SandboxRegistryHost+"/"+ns+"/")
	return ok && len(image) <= 255 && cfRegistryDigest.MatchString(repo)
}

const (
	sandboxPreflightTTL      = 2 * time.Minute
	sandboxPreflightCapacity = 1024
)

type sandboxPreflightKey struct {
	namespace string
	image     string
	config    [sha256.Size]byte
}

type sandboxPreflightFlight struct {
	done     chan struct{}
	err      error
	canceled bool
}

type sandboxPreflightCache struct {
	mu      sync.Mutex
	ready   map[sandboxPreflightKey]time.Time
	pending map[sandboxPreflightKey]*sandboxPreflightFlight
}

func (c *sandboxPreflightCache) verify(ctx context.Context, key sandboxPreflightKey, probe func() error) error {
	for ctx.Err() == nil {
		c.mu.Lock()
		if time.Now().Before(c.ready[key]) {
			c.mu.Unlock()
			return nil
		}
		if flight := c.pending[key]; flight != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-flight.done:
				if flight.canceled {
					continue
				}
				return flight.err
			}
		}
		flight := &sandboxPreflightFlight{done: make(chan struct{})}
		if c.pending == nil {
			c.pending = make(map[sandboxPreflightKey]*sandboxPreflightFlight)
		}
		c.pending[key] = flight
		c.mu.Unlock()

		err := probe()
		c.mu.Lock()
		if err == nil {
			if c.ready == nil {
				c.ready = make(map[sandboxPreflightKey]time.Time)
			}
			if len(c.ready) >= sandboxPreflightCapacity {
				for old := range c.ready {
					delete(c.ready, old)
					break
				}
			}
			c.ready[key] = time.Now().Add(sandboxPreflightTTL)
		}
		flight.err = err
		flight.canceled = err != nil && ctx.Err() != nil
		delete(c.pending, key)
		close(flight.done)
		c.mu.Unlock()
		return err
	}
	return ctx.Err()
}

func (s *Server) prepareCloudflareSandboxImages(ctx context.Context, ns string, containers []control.ContainerConfig) error {
	if len(containers) == 0 {
		return nil
	}
	client, err := opensandbox.New(s.Cfg.SandboxPrepareURL, s.Cfg.SandboxPrepareKey)
	if err != nil {
		return errors.New("OpenSandbox image preparation is not configured")
	}
	if err := client.ConfigureRegistry(s.Cfg.SandboxRegistryHost, s.Cfg.SandboxPullUsername, s.Cfg.SandboxPullPassword); err != nil {
		return err
	}
	config := sha256.Sum256(fmt.Appendf(nil, "%q %q %q %q %q", s.Cfg.SandboxPrepareURL,
		s.Cfg.SandboxPrepareKey, s.Cfg.SandboxRegistryHost, s.Cfg.SandboxPullUsername, s.Cfg.SandboxPullPassword))
	verified := map[string]bool{}
	for _, collection := range containers {
		for _, image := range collection.Images {
			if verified[image] {
				continue
			}
			if !s.managedSandboxImage(ns, image) {
				return errors.New("container image must use a digest in the configured namespace registry path")
			}
			key := sandboxPreflightKey{namespace: ns, image: image, config: config}
			if err := s.sandboxPreflight.verify(ctx, key, func() error { return client.ProbeImage(ctx, image) }); err != nil {
				return fmt.Errorf("OpenSandbox could not prepare the image: %w", err)
			}
			verified[image] = true
		}
	}
	return nil
}

func (s *Server) handleCloudflarePrepareImage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Image string `json:"image"`
	}
	if !decodeLimit(w, r, &req, 8<<10) {
		return
	}
	if err := s.prepareCloudflareSandboxImages(r.Context(), r.PathValue("account_id"), []control.ContainerConfig{{Images: map[string]string{"image": req.Image}}}); err != nil {
		cloudflareResult(w, map[string]string{"status": "error", "reason": err.Error()})
		return
	}
	cloudflareResult(w, map[string]string{"status": "ready"})
}
