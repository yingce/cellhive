//go:build linux

package sandboxexec

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestExecDeliversOutputBeforeStdinAndPreservesBytes(t *testing.T) {
	server := httptest.NewServer(Handler("secret"))
	defer server.Close()
	input, writer := io.Pipe()
	defer writer.Close()
	req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/exec", input)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer secret")
	options, err := json.Marshal(map[string]any{"argv": []string{"/bin/sh", "-c", "printf ready; cat; printf error >&2; exit 19"}})
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-CellHive-Exec", base64.RawURLEncoding.EncodeToString(options))
	client := server.Client()
	client.Timeout = 3 * time.Second
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.Status)
	}
	readFrame := func() (byte, []byte) {
		t.Helper()
		var header [5]byte
		if _, err := io.ReadFull(res.Body, header[:]); err != nil {
			t.Fatal(err)
		}
		size := binary.BigEndian.Uint32(header[1:])
		if size > 64<<10 {
			t.Fatalf("unexpected frame size %d", size)
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(res.Body, payload); err != nil {
			t.Fatal(err)
		}
		return header[0], payload
	}
	if kind, data := readFrame(); kind != 1 || string(data) != "ready" {
		t.Fatalf("first frame = %d %q", kind, data)
	}
	want := []byte{0, 0xff, 0x0a, 0x80}
	if _, err := writer.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	var out, stderr []byte
	for {
		kind, data := readFrame()
		switch kind {
		case 1:
			out = append(out, data...)
		case 2:
			stderr = append(stderr, data...)
		case 3:
			if !bytes.Equal(out, want) || string(stderr) != "error" || len(data) != 4 || binary.BigEndian.Uint32(data) != 19 {
				t.Fatalf("stdout=%v stderr=%q exit=%v", out, stderr, data)
			}
			return
		default:
			t.Fatalf("unknown frame %d", kind)
		}
	}
}

func TestExecRequiresToken(t *testing.T) {
	req := httptest.NewRequest("POST", "/exec", nil)
	res := httptest.NewRecorder()
	Handler("secret").ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", res.Code)
	}
}
