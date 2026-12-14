package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cellhive/internal/bucket"
	"cellhive/internal/r2"
)

type dashboardTestS3Bodies struct {
	bucket.Bucket
	s3 *bucket.S3Bucket
}

func (b dashboardTestS3Bodies) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasPrefix(key, "r2/.versions/") {
		return b.s3.Get(ctx, key)
	}
	return b.Bucket.Get(ctx, key)
}

func (b dashboardTestS3Bodies) RangedGet(ctx context.Context, key string, off, length int64) ([]byte, string, error) {
	return b.s3.RangedGet(ctx, key, off, length)
}

func TestDashboardR2PreviewWithLoopbackS3(t *testing.T) {
	const budget = 1 << 20
	type scenario struct {
		name            string
		size            int
		limit           int64
		badDigest       bool
		swapPublication bool
		expectStatus    int
		expectReads     int
		expectRange     string
		expectBody      string
	}
	stars := []scenario{
		{"dashboard one byte above legacy threshold", budget + 1, budget + 100, false, false, 422, 0, "", "r2_preview_unavailable"},
		{"dashboard exactly at threshold", budget, budget + 100, false, true, 206, 1, "bytes=0-1048576", "bc"},
		{"dashboard digest mismatch with same-shaped provider ETag", budget, budget + 100, true, false, 500, 1, "bytes=0-1048576", "published body changed"},
	}
	for _, c := range stars {
		t.Run(c.name, func(t *testing.T) {
			s := newScopeServer(t)
			base := s.R2.B
			body := bytes.Repeat([]byte("a"), c.size)
			copy(body, "abc")
			copy(body[len(body)-2:], "YZ")
			originalTag, err := s.R2.PutWithMeta(t.Context(), "acme", "files", "legacy", body, &r2.Metadata{Custom: map[string]string{"release": "old"}})
			if err != nil {
				t.Fatal(err)
			}
			if originalTag != fmt.Sprintf("%x", sha256.Sum256(body)) {
				t.Fatal("fixture is not an FS SHA-256 publication")
			}
			providerBody := bytes.Clone(body)
			if c.badDigest {
				providerBody[len(providerBody)-1] = 'Q'
			}
			var mu sync.Mutex
			var paths, ranges []string
			var swapErr error
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				paths = append(paths, req.URL.Path)
				ranges = append(ranges, req.Header.Get("Range"))
				if c.swapPublication {
					_, swapErr = r2.New(base).Put(req.Context(), "acme", "files", "legacy", []byte("new logical object"))
				}
				etag := "local-provider-etag"
				if c.badDigest {
					etag = originalTag
				}
				w.Header().Set("ETag", strconv.Quote(etag))
				w.Header().Set("Content-Length", strconv.Itoa(len(providerBody)))
				if req.Header.Get("Range") != "" {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(providerBody)-1, len(providerBody)))
					w.WriteHeader(http.StatusPartialContent)
				}
				_, _ = w.Write(providerBody)
			}))
			defer provider.Close()
			s3, err := bucket.NewS3Bucket(t.Context(), bucket.S3Options{Endpoint: provider.URL, Region: "test", Bucket: "test", PathStyle: true, AccessKey: "test", SecretKey: "test", DisableOptionalChecksums: true, MaxReadBytes: c.limit})
			if err != nil {
				t.Fatal(err)
			}
			s.R2.B = dashboardTestS3Bodies{Bucket: base, s3: s3}
			location := dashboardPath + "r2/object?bucket=files&key=legacy"
			request := httptest.NewRequest(http.MethodGet, location, nil)
			request.Header.Set("Range", "bytes=1-2")
			request = request.WithContext(context.WithValue(request.Context(), ctxScopeNS, "acme"))
			resp := httptest.NewRecorder()
			s.handleDashboardR2Get(resp, request)
			mu.Lock()
			defer mu.Unlock()
			if resp.Code != c.expectStatus || len(paths) != c.expectReads || (len(paths) > 0 && (!strings.Contains(paths[0], "/test/r2/.versions/") || ranges[0] != c.expectRange)) || swapErr != nil {
				t.Fatalf("status=%d body=%.250q paths=%v ranges=%v swap=%v", resp.Code, resp.Body.String(), paths, ranges, swapErr)
			}
			if c.expectStatus == 206 {
				wantRange := fmt.Sprintf("bytes 1-2/%d", c.size)
				if resp.Body.String() != c.expectBody || resp.Header().Get("etag") != originalTag || resp.Header().Get("Content-Range") != wantRange || resp.Header().Get(r2MetaHeader) == "" {
					t.Fatalf("incorrect response: %q header=%v", resp.Body.String(), resp.Header())
				}
			} else if !strings.Contains(resp.Body.String(), c.expectBody) {
				t.Fatalf("error body=%s want %s", resp.Body.String(), c.expectBody)
			}
			if c.swapPublication {
				version, err := r2.New(base).Open(t.Context(), "acme", "files", "legacy")
				if err != nil || version.ETag == originalTag {
					t.Fatal("logical version did not change")
				}
			}
			t.Logf("status=%d body=%.100q calls=%d range_header=%v content_range=%q", resp.Code, resp.Body.String(), len(paths), ranges, resp.Header().Get("Content-Range"))
		})
	}
}
