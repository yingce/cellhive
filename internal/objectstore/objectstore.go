// Package objectstore is the generic, prefix-scoped view over an object bucket.
// It is intentionally service-agnostic: any feature that keeps files under a
// bucket prefix (bundles, assets, capture manifests, caches, exports) builds on
// Objects instead of touching bucket.Bucket directly, so key-safety rules
// (prefix allow-list + traversal defence) live in exactly one place.
package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"cellhive/internal/bucket"
)

// ErrBadKey means a key is unsafe: outside the configured prefix, absolute, or
// containing traversal/backslash segments.
var ErrBadKey = errors.New("objectstore: unsafe key")

// Reserved top-level prefixes in the shared bucket. The bucket is a single
// namespace shared by every subsystem, so each prefix is owned by exactly one
// component. Create a store over a reserved prefix only via NewOwned with the
// matching owner; NewObjects refuses reserved prefixes outright.
const (
	PrefixCells      = "cells/"        // cell replication segments/owner records (replica)
	PrefixNodes      = "nodes/"        // node liveness leases
	PrefixNodeLogs   = "node-logs/"    // per-session recovery records
	PrefixFleet      = "fleet/"        // waker election
	PrefixDeploys    = "deploys/"      // legacy version pointers (control/artifacts)
	PrefixBundles    = "bundles/"      // artifacts: content-addressed worker bundles
	PrefixAssets     = "assets/"       // artifacts: versioned static assets
	PrefixSupervisor = "dosupervisor/" // do-supervisor capture manifest + sidecars
	PrefixWake       = "wake/"         // due-timer wake index (waker)
	PrefixR2         = "r2/"           // R2 binding objects
	PrefixR2Meta     = "r2meta/"       // R2 binding object metadata sidecars
	PrefixPITR       = "pitr/"         // D1 point-in-time recovery archive
	PrefixR2Usage    = "r2usage/"      // R2 approximate usage ledger
)

// Owners of the reserved prefixes.
const (
	OwnerReplica    = "replica"
	OwnerNodeLog    = "node-log"
	OwnerWaker      = "waker"
	OwnerArtifacts  = "artifacts"
	OwnerSupervisor = "do-supervisor"
	OwnerPITR       = "pitr"
	OwnerR2         = "r2"
)

var reserved = []struct{ Prefix, Owner string }{
	{PrefixCells, OwnerReplica},
	{PrefixPITR, OwnerPITR},
	{PrefixNodes, OwnerNodeLog},
	{PrefixNodeLogs, OwnerNodeLog},
	{PrefixFleet, OwnerWaker},
	{PrefixDeploys, OwnerArtifacts},
	{PrefixBundles, OwnerArtifacts},
	{PrefixAssets, OwnerArtifacts},
	{PrefixSupervisor, OwnerSupervisor},
	{PrefixWake, OwnerWaker},
	{PrefixR2, OwnerR2},
	{PrefixR2Meta, OwnerR2},
	{PrefixR2Usage, OwnerR2},
}

// normalizePrefix guarantees a single trailing slash so a prefix cannot match a
// sibling (e.g. "fleet/" vs "fleet-old/").
func normalizePrefix(prefix string) string {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return prefix
}

// OwnerOf returns the owner subsystem of a reserved prefix, or "" if the prefix
// is not reserved.
func OwnerOf(prefix string) string {
	p := normalizePrefix(prefix)
	for _, r := range reserved {
		if strings.HasPrefix(p, r.Prefix) {
			return r.Owner
		}
	}
	return ""
}

// ReservedPrefixes returns every reserved prefix (copy).
func ReservedPrefixes() []string {
	out := make([]string, 0, len(reserved))
	for _, r := range reserved {
		out = append(out, r.Prefix)
	}
	return out
}

// Objects is a prefix-scoped view over a bucket. Get/Put/Delete/PresignGet/List
// reject any key that is not under Prefix.
type Objects struct {
	B      bucket.Bucket
	Prefix string

	owner string
	err   error
}

// NewObjects creates a prefix-scoped object view for a NON-reserved prefix. A
// reserved prefix (cells/, nodes/, fleet/, bundles/, assets/, dosupervisor/)
// must be opened via NewOwned by its owning subsystem; the returned store then
// fails every operation with a clear error.
func NewObjects(b bucket.Bucket, prefix string) *Objects {
	o := &Objects{B: b, Prefix: normalizePrefix(prefix)}
	if owner := OwnerOf(o.Prefix); owner != "" {
		o.err = fmt.Errorf("objectstore: prefix %q is reserved for %q; use NewOwned(b, %q, %q)", o.Prefix, owner, o.Prefix, owner)
	}
	return o
}

// NewOwned creates a store over a reserved prefix, but only for its owner.
func NewOwned(b bucket.Bucket, prefix, owner string) *Objects {
	o := &Objects{B: b, Prefix: normalizePrefix(prefix), owner: owner}
	if want := OwnerOf(o.Prefix); want != "" && want != owner {
		o.err = fmt.Errorf("objectstore: prefix %q is owned by %q, not %q", o.Prefix, want, owner)
	}
	return o
}

func (o *Objects) key(key string) (string, error) {
	if o.err != nil {
		return "", o.err
	}
	if o.B == nil || o.Prefix == "" || !strings.HasPrefix(key, o.Prefix) {
		return "", ErrBadKey
	}
	if strings.Contains(key, "..") || strings.Contains(key, "\\") || strings.HasPrefix(key, "/") {
		return "", ErrBadKey
	}
	return key, nil
}

// Get returns an object's bytes.
func (o *Objects) Get(ctx context.Context, key string) ([]byte, error) {
	k, err := o.key(key)
	if err != nil {
		return nil, err
	}
	data, _, err := o.B.Get(ctx, k)
	return data, err
}

// GetVersion/ConditionalCreate/CAS preserve prefix ownership on coordination
// records as well as ordinary payload objects.
func (o *Objects) GetVersion(ctx context.Context, key string) ([]byte, string, error) {
	k, err := o.key(key)
	if err != nil {
		return nil, "", err
	}
	return o.B.Get(ctx, k)
}
func (o *Objects) ConditionalCreate(ctx context.Context, key string, value []byte) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	return o.B.ConditionalCreate(ctx, k, value)
}
func (o *Objects) CAS(ctx context.Context, key string, value []byte, etag string) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	return o.B.CAS(ctx, k, value, etag)
}

func (o *Objects) ConditionalDelete(ctx context.Context, key, etag string) error {
	k, err := o.key(key)
	if err != nil {
		return err
	}
	return o.B.ConditionalDelete(ctx, k, etag)
}

// RangedGet reads a range through the same owned-prefix validation as Get.
func (o *Objects) RangedGet(ctx context.Context, key string, off, length int64) ([]byte, string, error) {
	k, err := o.key(key)
	if err != nil {
		return nil, "", err
	}
	return o.B.RangedGet(ctx, k, off, length)
}

// Stat returns an object's size and etag through a point lookup. It never
// falls back to List or a full-body read when the backend lacks Stat support.
func (o *Objects) Stat(ctx context.Context, key string) (int64, string, error) {
	k, err := o.key(key)
	if err != nil {
		return 0, "", err
	}
	statter, ok := o.B.(bucket.Statter)
	if !ok {
		return 0, "", bucket.ErrNotSupported
	}
	return statter.Stat(ctx, k)
}

// Put stores an object and returns its etag.
func (o *Objects) Put(ctx context.Context, key string, data []byte) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	return o.B.Put(ctx, k, data)
}

// Delete removes an object (missing key is not an error).
func (o *Objects) Delete(ctx context.Context, key string) error {
	k, err := o.key(key)
	if err != nil {
		return err
	}
	return o.B.Delete(ctx, k)
}

// PresignGet returns a short-lived read URL for an object.
func (o *Objects) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	return o.B.PresignGet(ctx, k, ttl)
}

// List returns keys under the prefix (operator/diagnostic use only; never on a
// hot path).
func (o *Objects) List(ctx context.Context) ([]string, error) {
	if o.err != nil {
		return nil, o.err
	}
	return o.B.List(ctx, o.Prefix)
}

// ListPrefix lists keys under a sub-prefix that must stay within this store's
// prefix (cold path; used by delete/cleanup).
// ListPage returns one cursor page of object keys under prefix (which must sit
// inside the owned prefix). It uses the bucket's PagedLister when available so
// large prefixes are not materialised (ADR-169); the fallback slices a full
// List. next is the exclusive cursor ("" when exhausted).
func (o *Objects) ListPage(ctx context.Context, prefix, after string, limit int) ([]bucket.ObjectInfo, string, error) {
	if o.err != nil {
		return nil, "", o.err
	}
	if !strings.HasPrefix(prefix, o.Prefix) || strings.Contains(prefix, "..") {
		return nil, "", ErrBadKey
	}
	if after != "" && (!strings.HasPrefix(after, o.Prefix) || strings.Contains(after, "..")) {
		return nil, "", ErrBadKey
	}
	if limit <= 0 {
		limit = 1000
	}
	if pl, ok := o.B.(bucket.PagedLister); ok {
		return pl.ListPage(ctx, prefix, after, limit)
	}
	keys, err := o.B.List(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	sort.Strings(keys)
	out := make([]bucket.ObjectInfo, 0, limit)
	for _, k := range keys {
		if k <= after {
			continue
		}
		if len(out) == limit {
			return out, out[len(out)-1].Key, nil
		}
		out = append(out, bucket.ObjectInfo{Key: k})
	}
	return out, "", nil
}

func (o *Objects) ListPrefix(ctx context.Context, prefix string) ([]string, error) {
	if o.err != nil {
		return nil, o.err
	}
	if !strings.HasPrefix(prefix, o.Prefix) || strings.Contains(prefix, "..") {
		return nil, ErrBadKey
	}
	return o.B.List(ctx, prefix)
}

// ListWithResolvedValues exposes already-read bodies for cold discovery.
func (o *Objects) ListWithResolvedValues(ctx context.Context, prefix string) ([]string, map[string][]byte, error) {
	if _, err := o.key(prefix); err != nil {
		return nil, nil, err
	}
	if l, ok := o.B.(bucket.ResolvedLister); ok {
		keys, values, err := l.ListWithResolvedValues(ctx, prefix)
		if err != nil {
			return nil, nil, err
		}
		for k := range values {
			if _, err := o.key(k); err != nil {
				return nil, nil, err
			}
			if !strings.HasPrefix(k, prefix) {
				return nil, nil, ErrBadKey
			}
		}
		return keys, values, nil
	}
	keys, err := o.ListPrefix(ctx, prefix)
	return keys, nil, err
}

// ListWithResolvedValuesExcept is cold discovery with caller-proven terminal
// objects removed before authority reads where supported. It never proves absence.
func (o *Objects) ListWithResolvedValuesExcept(ctx context.Context, prefix string, terminal map[string]bool) ([]string, map[string][]byte, error) {
	if _, err := o.key(prefix); err != nil {
		return nil, nil, err
	}
	var keys []string
	var values map[string][]byte
	var err error
	if l, ok := o.B.(bucket.FilteredResolvedLister); ok {
		keys, values, err = l.ListWithResolvedValuesExcept(ctx, prefix, terminal)
	} else {
		keys, values, err = o.ListWithResolvedValues(ctx, prefix)
	}
	if err != nil {
		return nil, nil, err
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, err := o.key(k); err != nil {
			return nil, nil, err
		}
		if !strings.HasPrefix(k, prefix) {
			return nil, nil, ErrBadKey
		}
		if !terminal[k] {
			out = append(out, k)
		}
	}
	for k := range values {
		if _, err := o.key(k); err != nil {
			return nil, nil, err
		}
		if !strings.HasPrefix(k, prefix) {
			return nil, nil, ErrBadKey
		}
	}
	return out, values, nil
}

// CommonPrefixes returns immediate child prefixes under prefix when the
// backend supports delimiter listings; otherwise it derives them from a full
// listing (still correct, just less efficient on very large prefixes).
func (o *Objects) CommonPrefixes(ctx context.Context, prefix, delimiter string) ([]string, error) {
	if o.err != nil {
		return nil, o.err
	}
	if !strings.HasPrefix(prefix, o.Prefix) || strings.Contains(prefix, "..") {
		return nil, ErrBadKey
	}
	if delimiter == "" {
		delimiter = "/"
	}
	if pl, ok := o.B.(bucket.PrefixLister); ok {
		return pl.CommonPrefixes(ctx, prefix, delimiter)
	}
	keys, err := o.B.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for _, key := range keys {
		rest := strings.TrimPrefix(key, prefix)
		i := strings.Index(rest, delimiter)
		if i < 0 {
			continue
		}
		seen[prefix+rest[:i]+delimiter] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out, nil
}

// ConditionalCreateReader preserves prefix validation for bounded-memory uploads.
func (o *Objects) ConditionalCreateReader(ctx context.Context, key string, src io.ReadSeeker, size int64) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	creator, ok := o.B.(bucket.StreamCreator)
	if !ok {
		return "", bucket.ErrNotSupported
	}
	return creator.ConditionalCreateReader(ctx, k, src, size)
}

// OpenReader retains prefix ownership for streaming immutable object reads.
func (o *Objects) OpenReader(ctx context.Context, key string) (io.ReadCloser, int64, string, error) {
	k, err := o.key(key)
	if err != nil {
		return nil, 0, "", err
	}
	reader, ok := o.B.(bucket.StreamReader)
	if !ok {
		return nil, 0, "", bucket.ErrNotSupported
	}
	return reader.OpenReader(ctx, k)
}

// PutReader validates ownership before an ordinary bounded-memory upload.
func (o *Objects) PutReader(ctx context.Context, key string, src io.ReadSeeker, size int64) (string, error) {
	k, err := o.key(key)
	if err != nil {
		return "", err
	}
	p, ok := o.B.(bucket.StreamPutter)
	if !ok {
		return "", bucket.ErrNotSupported
	}
	return p.PutReader(ctx, k, src, size)
}
