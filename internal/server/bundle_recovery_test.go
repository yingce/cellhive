package server

import (
	"context"
	"errors"
	"testing"

	"cellhive/internal/artifacts"
	"cellhive/internal/bucket"
	"cellhive/internal/control"
)

func TestBundleRetryVerifiesContentAndRetainsUnfinishedUploadFence(t *testing.T) {
	s := newControlServer(t)
	enableDurableReclamation(t, s)
	ctx := t.Context()
	body := []byte("export default {}")
	sha := seedReclamationBundle(t, s, string(body))
	op, err := s.Control.BeginArtifact(ctx, "bundle", sha, "", "upload", "lost-client")
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := s.artifactStore().PutBundle(ctx, body)
	if err != nil || got != sha {
		t.Fatalf("verified retry: %s %v", got, err)
	}
	if err := s.Control.SetGCMark(ctx, "bundle", sha, 1); err != nil {
		t.Fatal(err)
	}
	if _, claimed, err := s.Control.ClaimArtifactGC(ctx, "bundle", sha, "gc", 0); err != nil || claimed {
		t.Fatalf("unresolved upload lost GC fence: %t %v", claimed, err)
	}
	if _, err := s.Control.BeginArtifact(ctx, "bundle", sha, "", "upload", "other"); !errors.Is(err, control.ErrArtifactUnavailable) {
		t.Fatal("original upload fence removed", err)
	}
	if _, err := s.Control.Deploy(ctx, "acme", "web", control.DeploySpec{BundleSHA: sha}, "test"); err != nil {
		t.Fatal(err)
	}
	if err := s.Control.FinishArtifact(ctx, op, sha, int64(len(body)), true); err != nil {
		t.Fatal(err)
	}
}

func TestBundleCompletionOutlivesClientCancellation(t *testing.T) {
	s := newControlServer(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.Bucket = &cancelBundleWriter{Bucket: s.Bucket, cancel: cancel}
	if _, _, err := s.artifactStore().PutBundle(ctx, []byte("known-complete")); err != nil {
		t.Fatal("completed I/O retained client cancellation", err)
	}
	rows, err := s.Control.ReclamationStatus(t.Context())
	if err != nil || len(rows) != 0 {
		t.Fatalf("completed operation remained pinned: %v %v", rows, err)
	}
}

type cancelBundleWriter struct {
	bucket.Bucket
	cancel context.CancelFunc
}

func (b *cancelBundleWriter) ConditionalCreate(ctx context.Context, key string, body []byte) (string, error) {
	etag, err := b.Bucket.ConditionalCreate(ctx, key, body)
	if err == nil {
		b.cancel()
	}
	return etag, err
}

func TestBundleRetryNeverUnlocksUncertainDeletion(t *testing.T) {
	s := newControlServer(t)
	ctx := t.Context()
	body := []byte("uncertain-deletion")
	sha, _, err := s.artifactStore().PutBundle(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	s.Cfg.BundleGCGrace = 0
	s.Bucket = &reclamationBucket{Bucket: s.Bucket, deleteErr: context.DeadlineExceeded}
	if _, err := s.ArtifactGCPass(ctx, "bundle"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, _, err := artifacts.New(s.Bucket).PutBundle(ctx, body); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.artifactStore().PutBundle(ctx, body); !errors.Is(err, control.ErrArtifactUnavailable) {
		t.Fatal("unknown deletion was cleared by matching content", err)
	}
	if _, err := s.Control.Deploy(ctx, "acme", "web", control.DeploySpec{BundleSHA: sha}, "test"); !errors.Is(err, control.ErrArtifactUnavailable) {
		t.Fatal("unknown deletion admitted a reference", err)
	}
}

func TestBundleRetryCannotValidateMissingOrCorruptContent(t *testing.T) {
	for _, content := range []string{"missing", "corrupt"} {
		t.Run(content, func(t *testing.T) {
			s := newControlServer(t)
			ctx := t.Context()
			body := []byte("correct")
			sha := artifacts.Hash(body)
			if content != "missing" {
				if _, err := s.Bucket.ConditionalCreate(ctx, artifacts.BundleKey(sha), []byte(content)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Control.BeginArtifact(ctx, "bundle", sha, "", "upload", "old"); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.artifactStore().PutBundle(ctx, body); err == nil {
				t.Fatal("unverified bundle accepted")
			}
			if _, err := s.Control.Deploy(ctx, "acme", "web", control.DeploySpec{BundleSHA: sha}, "test"); !errors.Is(err, control.ErrArtifactUnavailable) {
				t.Fatal("unverified bundle referenced", err)
			}
		})
	}
}
