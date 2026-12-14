package r2

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"cellhive/internal/bucket"
)

type DashboardSnapshot struct {
	Snapshot
	opaqueETag bool
}

func (s *Store) OpenDashboard(ctx context.Context, ns, name, key string) (*DashboardSnapshot, error) {
	p, _, err := s.readPublication(ctx, ns, name, key)
	if err != nil {
		return nil, err
	}
	return &DashboardSnapshot{
		Snapshot:   Snapshot{Size: p.Size, ETag: p.ETag, Metadata: p.Metadata, body: p.Body, store: s},
		opaqueETag: string(p.DashboardOpaqueETag) == "true",
	}, nil
}

func (v *DashboardSnapshot) hasBodyDigest() bool {
	return !v.opaqueETag && isSHA256Tag(v.ETag)
}

func isSHA256Tag(etag string) bool {
	if len(etag) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(etag)
	return err == nil
}

func matchesBodyDigest(etag string, data []byte) bool {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]) == etag
}

var ErrPreviewUnavailable = errors.New("r2: bounded range verification is unavailable for this migrated object")

const migratedPreviewMaxBytes = 1 << 20

func (v *DashboardSnapshot) GetPreviewRange(ctx context.Context, off, length int64) ([]byte, error) {
	if off < 0 || off > v.Size || length < 0 {
		return nil, fmt.Errorf("r2: invalid range")
	}
	length = min(length, v.Size-off)
	if length == 0 {
		return []byte{}, nil
	}
	_, localFS := v.store.B.(*bucket.FSBucket)
	if !v.hasBodyDigest() || localFS {
		data, etag, err := v.store.bodyObjects().RangedGet(ctx, v.body, off, length)
		if err != nil {
			return nil, err
		}
		if etag != v.ETag || int64(len(data)) != length {
			return nil, fmt.Errorf("r2: published body changed")
		}
		return data, nil
	}
	if v.Size > migratedPreviewMaxBytes {
		return nil, ErrPreviewUnavailable
	}
	// Fetch at most one byte beyond the published size. This detects an
	// unexpected suffix and bounds the read even if the file was replaced.
	full, _, err := v.store.bodyObjects().RangedGet(ctx, v.body, 0, v.Size+1)
	if err != nil {
		return nil, err
	}
	if int64(len(full)) != v.Size || !matchesBodyDigest(v.ETag, full) {
		return nil, fmt.Errorf("r2: published body changed")
	}
	return full[off : off+length], nil
}

// GetBounded downloads one verified snapshot within the interactive memory budget.
func (v *DashboardSnapshot) GetBounded(ctx context.Context, limit int64) ([]byte, error) {
	if v.Size > limit {
		return nil, ErrDownloadTooLarge
	}
	if v.Size == 0 {
		size, etag, err := v.store.bodyObjects().Stat(ctx, v.body)
		if err != nil {
			return nil, err
		}
		match := etag == v.ETag
		if v.hasBodyDigest() {
			match = matchesBodyDigest(v.ETag, nil)
		}
		if size != 0 || !match {
			return nil, fmt.Errorf("r2: published body changed")
		}
		return []byte{}, nil
	}
	data, etag, err := v.store.bodyObjects().RangedGet(ctx, v.body, 0, v.Size+1)
	if err != nil {
		return nil, err
	}
	matches := etag == v.ETag
	if v.hasBodyDigest() {
		matches = matchesBodyDigest(v.ETag, data)
	}
	if int64(len(data)) != v.Size || !matches {
		return nil, fmt.Errorf("r2: published body changed")
	}
	return data, nil
}

var ErrDownloadTooLarge = errors.New("r2: object exceeds the Dashboard download limit")
