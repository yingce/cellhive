package opensandbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"time"
)

const (
	relayBinary = "/tmp/.cellhive-sandbox-exec"
	relayKey    = "/tmp/.cellhive-sandbox-exec-token"
)

type endpoint struct {
	Address string            `json:"endpoint"`
	Headers map[string]string `json:"headers"`
}

type Relay struct {
	api   endpoint
	token string
	http  *http.Client
}

// PrepareRelay attaches to a running byte-stream relay or installs it through
// execd. The caller serializes bootstrap per sandbox ID.
func (c *Client) PrepareRelay(ctx context.Context, id string, binary []byte) (*Relay, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	api, err := c.endpoint(ctx, id, "8080")
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, []byte(c.key))
	_, _ = io.WriteString(mac, "cellhive:opensandbox:relay:"+id)
	relay := &Relay{api: api, token: hex.EncodeToString(mac.Sum(nil)), http: c.http}
	if relay.ready(ctx) {
		return relay, nil
	}
	control, err := c.endpoint(ctx, id, "44772")
	if err != nil {
		return nil, err
	}
	if err := waitForReady(ctx, func() bool {
		return endpointReady(ctx, c.http, control, "/ping", "", http.StatusOK)
	}, "OpenSandbox execd did not become ready"); err != nil {
		return nil, err
	}
	if err := c.upload(ctx, control, relayBinary, binary, 700); err != nil {
		return nil, err
	}
	if err := c.upload(ctx, control, relayKey, []byte(relay.token), 600); err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]any{"command": relayBinary + " 8080 " + relayKey, "background": true})
	if err != nil {
		return nil, err
	}
	response, err := c.callRuntime(ctx, control, "/command", "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	response.Body.Close()
	if err := waitForReady(ctx, func() bool { return relay.ready(ctx) }, "OpenSandbox process relay did not become ready"); err != nil {
		return nil, err
	}
	return relay, nil
}

func waitForReady(ctx context.Context, ready func() bool, message string) error {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", message, ctx.Err())
		case <-tick.C:
		}
	}
	return nil
}

func (c *Client) endpoint(ctx context.Context, id, port string) (endpoint, error) {
	var result endpoint
	if !identifier.MatchString(id) {
		return result, errors.New("invalid OpenSandbox instance ID")
	}
	if err := c.request(ctx, http.MethodGet, "/sandboxes/"+id+"/endpoints/"+port, nil, &result); err != nil {
		return result, err
	}
	addr := result.Address
	if !strings.Contains(addr, "://") {
		addr = c.scheme + "://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return endpoint{}, errors.New("invalid OpenSandbox endpoint")
	}
	result.Address = strings.TrimRight(u.String(), "/")
	return result, nil
}

// execd expects mode as an integer whose digits represent octal permissions.
func (c *Client) upload(ctx context.Context, target endpoint, path string, data []byte, mode uint32) error {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	meta, err := writer.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {`form-data; name="metadata"; filename="metadata.json"`},
		"Content-Type":        {"application/json"},
	})
	if err != nil {
		return err
	}
	if err := json.NewEncoder(meta).Encode(map[string]any{"path": path, "mode": mode}); err != nil {
		return err
	}
	file, err := writer.CreateFormFile("file", "payload")
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return err
	}
	if err := writer.Close(); err != nil {
		return err
	}
	response, err := c.callRuntime(ctx, target, "/files/upload", writer.FormDataContentType(), &body)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (c *Client) callRuntime(ctx context.Context, target endpoint, path, mime string, body io.Reader) (*http.Response, error) {
	req, err := target.request(ctx, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", mime)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("OpenSandbox execution endpoint unavailable")
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		res.Body.Close()
		return nil, fmt.Errorf("OpenSandbox execution endpoint returned HTTP %d", res.StatusCode)
	}
	return res, nil
}

func (e endpoint) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, e.Address+path, body)
	if err != nil {
		return nil, err
	}
	for name, value := range e.Headers {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), "Opensandbox-") {
			req.Header.Set(name, value)
		}
	}
	return req, nil
}

func (r *Relay) ready(ctx context.Context) bool {
	return endpointReady(ctx, r.http, r.api, "/ready", r.token, http.StatusNoContent)
}

func endpointReady(ctx context.Context, client *http.Client, target endpoint, path, token string, status int) bool {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	req, err := target.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return false
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	result, err := client.Do(req)
	if err != nil {
		return false
	}
	defer result.Body.Close()
	return result.StatusCode == status
}

// ProbeImage checks a runtime pull by starting a disposable sandbox and waiting
// for its execd. A short provider TTL also covers ambiguous create responses.
func (c *Client) ProbeImage(ctx context.Context, image string) (retErr error) {
	id := rand.Text()
	instance, err := c.Create(ctx, CreateOptions{
		Attachment: "probe-" + id, Generation: id, Image: image,
		Entrypoint: []string{"sleep", "infinity"}, TTLSeconds: 120,
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		retErr = errors.Join(retErr, c.Destroy(cleanup, instance.ID))
	}()
	startup, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	execd, err := c.endpoint(startup, instance.ID, "44772")
	if err != nil {
		return err
	}
	return waitForReady(startup, func() bool {
		return endpointReady(startup, c.http, execd, "/ping", "", http.StatusOK)
	}, "OpenSandbox image probe did not become ready")
}
