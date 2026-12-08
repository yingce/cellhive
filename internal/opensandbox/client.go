// Package opensandbox calls the OpenSandbox lifecycle API from the DO runtime.
package opensandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const attachmentLabel = "cellhive-attachment"
const generationLabel = "cellhive-generation"
const imageLabel = "cellhive-image"

func imageIdentity(image string) string {
	hash := sha256.Sum256([]byte(image))
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(hash[:])
}

var (
	ErrNotFound            = errors.New("OpenSandbox instance not found")
	errUnsupportedInstance = errors.New("unsupported OpenSandbox instance type")
	ErrAttachmentConflict  = errors.New("multiple OpenSandbox instances match the attachment")
	identifier             = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
)

type Client struct {
	base         string
	scheme       string
	key          string
	http         *http.Client
	registryHost string
	registryAuth map[string]string
}

// New accepts the base URL of the lifecycle API, including its version prefix.
func New(base, key string) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") || key == "" || strings.ContainsAny(key, "\r\n") {
		return nil, errors.New("OpenSandbox requires an HTTP(S) lifecycle API URL and key")
	}
	return &Client{
		base:   strings.TrimRight(u.String(), "/"),
		scheme: u.Scheme,
		key:    key,
		http: &http.Client{
			Timeout: 90 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// ConfigureRegistry authenticates pulls from exactly one configured registry.
func (c *Client) ConfigureRegistry(host, username, password string) error {
	if username == "" && password == "" {
		return nil
	}
	if host == "" || username == "" || password == "" {
		return errors.New("OpenSandbox registry pull requires host, username and password")
	}
	c.registryHost = host
	c.registryAuth = map[string]string{"username": username, "password": password}
	return nil
}

type Sandbox struct {
	CreatedAt time.Time         `json:"createdAt"`
	ID        string            `json:"id"`
	Metadata  map[string]string `json:"metadata"`
	Image     struct {
		URI string `json:"uri"`
	} `json:"image"`
	Status struct {
		State string `json:"state"`
	} `json:"status"`
}

type CreateOptions struct {
	Application string
	Namespace   string
	Attachment  string
	Generation  string
	Image       string
	Entrypoint  []string
	Env         map[string]string
	Instance    string
	TTLSeconds  int
}

// CPU values are decimal cores to preserve Cloudflare lite's exact 1/16 vCPU.
var instanceLimits = map[string]struct{ cpu, memory string }{
	"lite":       {"0.0625", "256Mi"},
	"basic":      {"0.25", "1Gi"},
	"standard-1": {"0.5", "4Gi"},
	"standard-2": {"1", "6Gi"},
	"standard-3": {"2", "8Gi"},
	"standard-4": {"4", "12Gi"},
}

func (c *Client) Create(ctx context.Context, opts CreateOptions) (Sandbox, error) {
	var sandbox Sandbox
	if !identifier.MatchString(opts.Attachment) || !identifier.MatchString(opts.Generation) || opts.Image == "" || len(opts.Entrypoint) == 0 {
		return sandbox, errors.New("invalid OpenSandbox attachment, generation, image or entrypoint")
	}
	if opts.TTLSeconds <= 0 {
		opts.TTLSeconds = 15 * 60
	}
	if opts.Instance == "" {
		opts.Instance = "lite"
	}
	limits, ok := instanceLimits[opts.Instance]
	if !ok {
		return sandbox, errUnsupportedInstance
	}
	image := map[string]any{"uri": opts.Image}
	if c.registryAuth != nil && strings.HasPrefix(opts.Image, c.registryHost+"/") {
		image["auth"] = c.registryAuth
	}
	metadata := map[string]string{attachmentLabel: opts.Attachment, generationLabel: opts.Generation, imageLabel: imageIdentity(opts.Image)}
	if opts.Application != "" {
		metadata[applicationLabel] = opts.Application
		metadata[namespaceLabel] = namespaceID(opts.Namespace)
	}
	payload := map[string]any{
		"image":          image,
		"entrypoint":     opts.Entrypoint,
		"env":            opts.Env,
		"timeout":        opts.TTLSeconds,
		"metadata":       metadata,
		"resourceLimits": map[string]string{"cpu": limits.cpu, "memory": limits.memory},
		"networkPolicy":  map[string]string{"defaultAction": "deny"},
	}
	if err := c.request(ctx, http.MethodPost, "/sandboxes", payload, &sandbox); err != nil {
		return sandbox, err
	}
	if !identifier.MatchString(sandbox.ID) {
		return Sandbox{}, errors.New("OpenSandbox returned an invalid instance ID")
	}
	return sandbox, nil
}

// Find recovers a backend instance using its stable attachment identity.
// Ambiguous results fail closed instead of adopting or deleting either instance.
func (c *Client) Find(ctx context.Context, attachment string) (Sandbox, error) {
	if !identifier.MatchString(attachment) {
		return Sandbox{}, errors.New("invalid OpenSandbox attachment")
	}
	query := url.Values{
		"metadata": {attachmentLabel + "=" + attachment},
		"pageSize": {"2"},
	}
	var result struct {
		Items      []Sandbox `json:"items"`
		Pagination struct {
			HasNextPage bool `json:"hasNextPage"`
		} `json:"pagination"`
	}
	if err := c.request(ctx, http.MethodGet, "/sandboxes?"+query.Encode(), nil, &result); err != nil {
		return Sandbox{}, err
	}
	if len(result.Items) > 1 || result.Pagination.HasNextPage {
		return Sandbox{}, ErrAttachmentConflict
	}
	if len(result.Items) == 0 {
		return Sandbox{}, ErrNotFound
	}
	found := result.Items[0]
	if !identifier.MatchString(found.ID) || !identifier.MatchString(found.Metadata[generationLabel]) || found.Metadata[attachmentLabel] != attachment {
		return Sandbox{}, errors.New("OpenSandbox returned an invalid attachment")
	}
	return found, nil
}

func (c *Client) Destroy(ctx context.Context, id string) error {
	if !identifier.MatchString(id) {
		return errors.New("invalid OpenSandbox instance ID")
	}
	err := c.request(ctx, http.MethodDelete, "/sandboxes/"+id, nil, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (c *Client) request(ctx context.Context, method, path string, payload, result any) error {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("OPEN-SANDBOX-API-KEY", c.key)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("OpenSandbox request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("OpenSandbox %s failed with HTTP %d", method, resp.StatusCode)
	}
	if result != nil {
		return json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(result)
	}
	return nil
}

func (c *Client) Renew(ctx context.Context, id string, after time.Duration) error {
	if !identifier.MatchString(id) || after <= 0 {
		return errors.New("invalid OpenSandbox instance ID or deadline")
	}
	return c.request(ctx, http.MethodPost, "/sandboxes/"+id+"/renew-expiration", map[string]time.Time{
		"expiresAt": time.Now().UTC().Add(after),
	}, nil)
}
