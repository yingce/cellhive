package opensandbox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"
)

// Handler serves the host-only DO attachment API over loopback.
type Handler struct {
	Client *Client
	Token  string
	Binary []byte

	mu      sync.Mutex
	entries map[string]*attachment
}

type attachment struct {
	sync.Mutex
	refs      int
	uncertain time.Time
}

type startRequest struct {
	Image    string            `json:"image"`
	Argv     []string          `json:"entrypoint"`
	Env      map[string]string `json:"env"`
	Instance string            `json:"instance"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+h.Token)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	scope := r.Header.Get("X-CellHive-Attachment")
	if scope == "" || len(scope) > 4096 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var images []string
	if value := r.Header.Get("X-CellHive-Images"); value != "" {
		if len(value) > 8<<10 || json.Unmarshal([]byte(value), &images) != nil || len(images) == 0 || len(images) > 16 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	hash := sha256.Sum256([]byte(scope))
	key := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(hash[:])
	e := h.acquire(key)
	instance, err := h.Client.Find(r.Context(), key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		h.release(key, e)
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	// The Docker backend may return an arbitrary tag of the image. Prefer
	// the identity recorded at creation; use the provider URI for legacy instances.
	imageID := instance.Metadata[imageLabel]
	compatible := images == nil || slices.ContainsFunc(images, func(image string) bool {
		if imageID != "" {
			return imageID == imageIdentity(image)
		}
		return image == instance.Image.URI
	})
	switch r.Method + " " + r.URL.Path {
	case "GET /status":
		h.release(key, e)
		if !compatible {
			instance = Sandbox{}
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": instance.ID, "state": instance.Status.State})
	case "POST /start":
		defer h.release(key, e)
		if e.uncertain.After(time.Now()) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var req startRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&req) != nil || req.Image == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if images != nil && !slices.Contains(images, req.Image) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(req.Argv) == 0 {
			req.Argv = []string{"sleep", "infinity"}
		}
		var gen [16]byte
		if _, err := rand.Read(gen[:]); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		// Finish the provider request even if the invoking DO is evicted. A
		// subsequent start must query the attachment before making another.
		application := r.Header.Get("X-CellHive-Application")
		namespace := r.Header.Get("X-CellHive-Sandbox-Namespace")
		if application != "" && (!managementID.MatchString(application) || (namespace == "" || len(namespace) > 2048)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Instance != "" {
			if _, ok := instanceLimits[req.Instance]; !ok {
				http.Error(w, errUnsupportedInstance.Error(), http.StatusBadRequest)
				return
			}
		}
		if instance.ID != "" {
			// An active instance without a reported image cannot be safely
			// adopted or replaced.
			terminal := instance.Status.State == "Terminated" || instance.Status.State == "Failed"
			if !terminal && (compatible || (imageID == "" && (instance.Image.URI == "" || instance.Image.URI == "unknown"))) {
				w.WriteHeader(http.StatusConflict)
				return
			}
			if h.Client.Destroy(r.Context(), instance.ID) != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 95*time.Second)
		defer cancel()
		instance, err = h.Client.Create(ctx, CreateOptions{
			Application: application, Namespace: namespace,
			Attachment: key, Generation: hex.EncodeToString(gen[:]), Image: req.Image, Entrypoint: req.Argv, Env: req.Env, Instance: req.Instance,
		})
		if err != nil {
			h.deferRetry(key, e)
			slog.Warn("OpenSandbox create failed", "error", err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": instance.ID, "state": instance.Status.State})
	case "POST /destroy":
		defer h.release(key, e)
		if instance.ID == "" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if instance.ID != r.Header.Get("X-CellHive-Instance") {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if h.Client.Destroy(r.Context(), instance.ID) != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "POST /timeout":
		defer h.release(key, e)
		if !compatible || instance.ID == "" || instance.ID != r.Header.Get("X-CellHive-Instance") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req struct {
			Seconds int `json:"seconds"`
		}
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&req) != nil || req.Seconds <= 0 || req.Seconds > 3600 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if h.Client.Renew(r.Context(), instance.ID, time.Duration(req.Seconds)*time.Second) != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "POST /exec":
		if !compatible || instance.ID == "" || instance.ID != r.Header.Get("X-CellHive-Instance") {
			h.release(key, e)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		relay, err := h.Client.PrepareRelay(r.Context(), instance.ID, h.Binary)
		h.release(key, e)
		if err != nil {
			slog.Warn("OpenSandbox process relay unavailable", "error", err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		h.exec(w, r, relay)
	default:
		h.release(key, e)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (h *Handler) exec(w http.ResponseWriter, r *http.Request, relay *Relay) {
	options := r.Header.Get("X-CellHive-Exec")
	if len(options) > 32<<10 || options == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if _, err := base64.RawURLEncoding.DecodeString(options); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctrl := http.NewResponseController(w)
	if ctrl.EnableFullDuplex() != nil {
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	req, err := relay.api.request(r.Context(), http.MethodPost, "/exec", r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	req.Header.Set("Authorization", "Bearer "+relay.token)
	req.Header.Set("X-CellHive-Exec", options)
	res, err := relay.http.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(res.StatusCode)
	if ctrl.Flush() != nil {
		return
	}
	buf := make([]byte, 32<<10)
	for {
		n, err := res.Body.Read(buf)
		if n > 0 {
			if _, writeErr := w.Write(buf[:n]); writeErr != nil || ctrl.Flush() != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				panic(http.ErrAbortHandler)
			}
			return
		}
	}
}

func (h *Handler) deferRetry(key string, e *attachment) {
	const delay = 2 * time.Minute
	e.uncertain = time.Now().Add(delay)
	time.AfterFunc(delay, func() {
		// A request may be in progress while the retry delay expires. Count
		// this cleanup as a regular attachment user so it cannot remove a
		// busy entry or replace an entry created after this timer.
		h.mu.Lock()
		if h.entries[key] != e {
			h.mu.Unlock()
			return
		}
		e.refs++
		h.mu.Unlock()
		e.Lock()
		h.release(key, e)
	})
}

func (h *Handler) acquire(key string) *attachment {
	h.mu.Lock()
	if h.entries == nil {
		h.entries = map[string]*attachment{}
	}
	e := h.entries[key]
	if e == nil {
		e = &attachment{}
		h.entries[key] = e
	}
	e.refs++
	h.mu.Unlock()
	e.Lock()
	return e
}

func (h *Handler) release(key string, e *attachment) {
	keep := e.uncertain.After(time.Now())
	e.Unlock()
	h.mu.Lock()
	e.refs--
	if !keep && e.refs == 0 {
		delete(h.entries, key)
	}
	h.mu.Unlock()
}
