package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"cellhive/internal/control"
)

const registryManagementPrefix = "cellhive-mgmt."
const registryManifestAccept = "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json"

var registryTag = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
var registryManifestDigest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var registryTransferPath = regexp.MustCompile(`^/v2/(.+)/(tags/list|manifests/(?:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|sha256:[a-f0-9]{64})|(?:blobs|referrers)/sha256:[a-f0-9]{64}|blobs/uploads/[A-Za-z0-9._-]*)$`)

type sandboxRegistryCredential struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (s *Server) sandboxRegistryCredential(ns string) (sandboxRegistryCredential, error) {
	f, err := os.Open(s.Cfg.SandboxRegistryPushFile)
	if err != nil {
		return sandboxRegistryCredential{}, err
	}
	defer f.Close()
	var config map[string]sandboxRegistryCredential
	if err := json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&config); err != nil {
		return sandboxRegistryCredential{}, err
	}
	value := config[ns]
	if value.Username == "" || value.Password == "" {
		return sandboxRegistryCredential{}, errors.New("namespace credential missing")
	}
	return value, nil
}

type registryManagementGrant struct {
	Namespace string
	Pull      bool
	Push      bool
	Expires   int64
}

func (s *Server) sandboxRegistryMAC(payload string) ([]byte, error) {
	key, err := s.Cfg.JWTKey("token/internal")
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, registryManagementPrefix+payload)
	return mac.Sum(nil), nil
}

func (s *Server) mintSandboxRegistryToken(grant registryManagementGrant, ttl time.Duration) (string, error) {
	grant.Expires = time.Now().Add(ttl).Unix()
	payload, err := json.Marshal(grant)
	if err != nil {
		return "", err
	}
	data := base64.RawURLEncoding.EncodeToString(payload)
	mac, err := s.sandboxRegistryMAC(data)
	if err != nil {
		return "", err
	}
	return registryManagementPrefix + data + "." + base64.RawURLEncoding.EncodeToString(mac), nil
}

func (s *Server) sandboxRegistryGrant(credential string) (registryManagementGrant, bool) {
	var grant registryManagementGrant
	if len(credential) > 1024 {
		return grant, false
	}
	payload, sig, ok := strings.Cut(strings.TrimPrefix(credential, registryManagementPrefix), ".")
	if !ok {
		return grant, false
	}
	mac, err := s.sandboxRegistryMAC(payload)
	signature, decodeErr := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || decodeErr != nil || !hmac.Equal(mac, signature) {
		return grant, false
	}
	data, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil || json.Unmarshal(data, &grant) != nil || grant.Expires <= time.Now().Unix() ||
		!cfRegistryNamespace.MatchString(grant.Namespace) {
		return grant, false
	}
	return grant, true
}

func (s *Server) registerSandboxRegistry(mux *http.ServeMux) {
	target, err := url.Parse(s.Cfg.SandboxRegistryUpstream)
	if err != nil || target.Host == "" || target.User != nil || target.RawQuery != "" ||
		target.Fragment != "" || (target.Path != "" && target.Path != "/") ||
		(target.Scheme != "http" && target.Scheme != "https") {
		return
	}
	proxy := &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) {
		p.SetURL(target)
		p.SetXForwarded()
	}}
	gateway := &sandboxRegistry{server: s, target: target, proxy: proxy,
		client: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
	mux.Handle("/v2/", gateway)
}

type sandboxRegistry struct {
	server *Server
	target *url.URL
	proxy  *httputil.ReverseProxy
	client *http.Client
}

func (g *sandboxRegistry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Host, g.server.Cfg.SandboxRegistryHost) {
		http.NotFound(w, r)
		return
	}
	username, password, basic := r.BasicAuth()
	if !basic || username != "v1" || !strings.HasPrefix(password, registryManagementPrefix) {
		// Container builds and runtime reads use the registry's own credentials.
		// Tag removal through the gateway requires a bounded management grant.
		if r.Method == http.MethodDelete || r.URL.Path == "/v2/gc/layers" || r.URL.Path == "/v2/_catalog" {
			http.Error(w, "image management credential required", http.StatusForbidden)
			return
		}
		g.proxy.ServeHTTP(w, r)
		return
	}
	grant, ok := g.server.sandboxRegistryGrant(password)
	if !ok {
		http.Error(w, "invalid image management credential", http.StatusUnauthorized)
		return
	}
	credential, err := g.server.sandboxRegistryCredential(grant.Namespace)
	if err != nil {
		http.Error(w, "namespace registry credential unavailable", http.StatusForbidden)
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v2/_catalog" && r.URL.Query().Get("tags") == "true" && grant.Pull {
		catalog, err := g.catalog(r.Context(), grant.Namespace, credential)
		if err != nil {
			http.Error(w, "registry catalog unavailable", 502)
			return
		}
		writeJSON(w, 200, map[string]any{"repositories": catalog})
		return
	}
	if r.URL.Path == "/v2/gc/layers" {
		http.Error(w, "registry garbage collection is managed by the operator", http.StatusNotImplemented)
		return
	}
	repo, tag, valid := g.managedTagPath(grant.Namespace, r.URL.Path)
	if r.Method != http.MethodDelete {
		r = r.Clone(r.Context())
		if !g.prepareTransfer(r, grant) {
			http.Error(w, "registry operation outside credential scope", http.StatusForbidden)
			return
		}
		r.SetBasicAuth(credential.Username, credential.Password)
		g.proxy.ServeHTTP(w, r)
		return
	}
	if !valid || r.URL.RawPath != "" {
		http.Error(w, "image operation outside namespace scope", http.StatusForbidden)
		return
	}
	if !grant.Push || !g.server.Cfg.SandboxRegistryUntag {
		http.Error(w, "registry tag removal is disabled", http.StatusForbidden)
		return
	}
	if g.server.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	digest, err := g.tagDigest(r.Context(), r.URL.Path, credential)
	if err != nil {
		http.Error(w, "registry tag unavailable", http.StatusNotFound)
		return
	}
	w.Header().Set("Docker-Content-Digest", digest)
	// Management deletes only a tag. Never ask the registry to delete a
	// manifest by digest or queue unrestricted garbage collection.
	full := g.server.Cfg.SandboxRegistryHost + "/" + repo
	for _, ref := range []string{full + "@" + digest, full + ":" + tag} {
		inUse, err := g.server.Control.ContainerImageReferenced(r.Context(), grant.Namespace, ref)
		if err != nil {
			http.Error(w, "cannot verify retained image references", 503)
			return
		}
		if inUse {
			http.Error(w, "image is referenced by a retained Worker version", 409)
			return
		}
	}
	res, err := g.request(r.Context(), http.MethodDelete, r.URL.Path, nil, credential)
	if err != nil {
		http.Error(w, "registry tag removal unavailable", 502)
		return
	}
	defer res.Body.Close()
	w.WriteHeader(res.StatusCode)
}

func (g *sandboxRegistry) prepareTransfer(r *http.Request, grant registryManagementGrant) bool {
	if r.URL.RawPath != "" {
		return false
	}
	if r.URL.Path == "/v2/" {
		return r.Method == http.MethodGet || r.Method == http.MethodHead
	}
	match := registryTransferPath.FindStringSubmatch(r.URL.Path)
	if match == nil || !g.namespaceRepository(grant.Namespace, match[1]) {
		return false
	}
	if strings.HasPrefix(match[2], "blobs/uploads/") {
		switch r.Method {
		case http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodPut:
			query, err := url.ParseQuery(r.URL.RawQuery)
			if err != nil || !grant.Push {
				return false
			}
			for _, source := range query["from"] {
				if !g.namespaceRepository(grant.Namespace, source) {
					if r.Method != http.MethodPost || match[2] != "blobs/uploads/" || query.Get("mount") == "" {
						return false
					}
					// Docker may suggest a source it cached under another
					// namespace. Fall back to a normal upload.
					query.Del("from")
					query.Del("mount")
					r.URL.RawQuery = query.Encode()
					break
				}
			}
			return true
		default:
			return false
		}
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		// A client needs to probe existing objects during a push.
		return grant.Pull || (grant.Push && r.Method == http.MethodHead)
	case http.MethodPut:
		return grant.Push && strings.HasPrefix(match[2], "manifests/")
	default:
		return false
	}
}

func (g *sandboxRegistry) namespaceRepository(ns, repo string) bool {
	return g.server.managedSandboxImage(ns, g.server.Cfg.SandboxRegistryHost+"/"+repo+"@sha256:"+strings.Repeat("0", 64))
}

func (g *sandboxRegistry) managedTagPath(ns, path string) (string, string, bool) {
	repo, tag, ok := strings.Cut(strings.TrimPrefix(path, "/v2/"), "/manifests/")
	return repo, tag, ok && registryTag.MatchString(tag) &&
		g.namespaceRepository(ns, repo)
}

func (g *sandboxRegistry) request(ctx context.Context, method, path string, query url.Values, credential sandboxRegistryCredential) (*http.Response, error) {
	u := *g.target
	u.Path = path
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(credential.Username, credential.Password)
	req.Header.Set("Accept", registryManifestAccept)
	return g.client.Do(req)
}

func (g *sandboxRegistry) tagDigest(ctx context.Context, path string, credential sandboxRegistryCredential) (string, error) {
	res, err := g.request(ctx, http.MethodHead, path, nil, credential)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	digest := res.Header.Get("Docker-Content-Digest")
	if res.StatusCode != 200 || !registryManifestDigest.MatchString(digest) {
		return "", errors.New("upstream manifest digest unavailable")
	}
	return digest, nil
}

func (g *sandboxRegistry) catalog(ctx context.Context, ns string, credential sandboxRegistryCredential) (map[string][]string, error) {
	repos, err := g.list(ctx, "/v2/_catalog", "repositories", credential)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, repo := range repos {
		if !g.namespaceRepository(ns, repo) {
			continue
		}
		tags, err := g.list(ctx, "/v2/"+repo+"/tags/list", "tags", credential)
		if err != nil {
			return nil, err
		}
		if len(tags) > 0 {
			out[repo] = tags
		}
	}
	return out, nil
}

func (g *sandboxRegistry) list(ctx context.Context, path, key string, credential sandboxRegistryCredential) ([]string, error) {
	var all []string
	query := url.Values{"n": {"100"}}
	for range 100 {
		res, err := g.request(ctx, http.MethodGet, path, query, credential)
		if err != nil {
			return nil, err
		}
		var data map[string]json.RawMessage
		err = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&data)
		res.Body.Close()
		var values []string
		if res.StatusCode != 200 || err != nil || json.Unmarshal(data[key], &values) != nil {
			return nil, fmt.Errorf("upstream registry list failed (HTTP %d)", res.StatusCode)
		}
		all = append(all, values...)
		link, linked := strings.CutPrefix(res.Header.Get("Link"), "<")
		if !linked {
			return all, nil
		}
		target, _, ok := strings.Cut(link, ">")
		next, err := url.Parse(target)
		if !ok || err != nil || next.Path != path || next.Query().Get("last") == "" ||
			next.Query().Get("last") == query.Get("last") {
			return nil, errors.New("invalid upstream registry pagination")
		}
		query.Set("last", next.Query().Get("last"))
	}
	return nil, errors.New("upstream registry pagination limit reached")
}
