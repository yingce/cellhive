// Package sandboxexec implements the byte stream used by the CellHive
// OpenSandbox adapter. The service runs inside the sandbox.
package sandboxexec

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

type options struct {
	Argv []string          `json:"argv"`
	Cwd  string            `json:"cwd,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
}

func Handler(token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /exec", serveExec)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func serveExec(w http.ResponseWriter, r *http.Request) {
	raw := r.Header.Get("X-CellHive-Exec")
	var opts options
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if len(raw) > 32<<10 || err != nil || json.Unmarshal(data, &opts) != nil || len(opts.Argv) == 0 || opts.Argv[0] == "" {
		http.Error(w, "invalid exec options", http.StatusBadRequest)
		return
	}
	if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
		http.Error(w, "full duplex HTTP unavailable", http.StatusNotImplemented)
		return
	}

	stdin, input, err := os.Pipe()
	if err != nil {
		http.Error(w, "unable to open stdin", http.StatusInternalServerError)
		return
	}
	defer stdin.Close()
	defer input.Close()

	cmd := exec.CommandContext(r.Context(), opts.Argv[0], opts.Argv[1:]...)
	cmd.Dir = opts.Cwd
	if cmd.Dir == "" {
		cmd.Dir = "/"
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = time.Second
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	for key, value := range opts.Env {
		if key == "" || strings.ContainsAny(key, "=\x00") || strings.ContainsRune(value, 0) {
			http.Error(w, "invalid process environment", http.StatusBadRequest)
			return
		}
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	cmd.Stdin = stdin
	frames := &frames{out: w}
	cmd.Stdout = stream{frames, 1}
	cmd.Stderr = stream{frames, 2}

	// A very short command can produce output before Start returns. Hold the
	// frame lock until the process-start HTTP status has been committed.
	frames.mu.Lock()
	if err := cmd.Start(); err != nil {
		// Copy goroutines are only started on a successful Start.
		frames.mu.Unlock()
		http.Error(w, "could not start process", http.StatusUnprocessableEntity)
		return
	}
	stdin.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_ = http.NewResponseController(w).Flush()
	frames.mu.Unlock()
	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		defer input.Close()
		_, _ = io.Copy(input, r.Body)
	}()

	err = cmd.Wait()
	exitCode := cmd.ProcessState.ExitCode()
	if r.Context().Err() == nil && (err == nil || exitCode >= 0) {
		var payload [4]byte
		binary.BigEndian.PutUint32(payload[:], uint32(exitCode))
		_, _ = frames.write(3, payload[:])
	}
	// The client closes its upload after it receives the exit frame. Closing
	// the pipe also releases an upload blocked behind a program that exited.
	input.Close()
	<-inputDone
}

type frames struct {
	mu  sync.Mutex
	out http.ResponseWriter
}

func (f *frames) write(kind byte, data []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var header [5]byte
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:], uint32(len(data)))
	if _, err := f.out.Write(header[:]); err != nil {
		return 0, err
	}
	n, err := f.out.Write(data)
	if err == nil {
		err = http.NewResponseController(f.out).Flush()
	}
	return n, err
}

type stream struct {
	frames *frames
	kind   byte
}

func (s stream) Write(data []byte) (int, error) {
	return s.frames.write(s.kind, data)
}
