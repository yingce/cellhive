// Package pitr publishes verified native LTX cuts for individual D1 databases.
package pitr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"time"

	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/ltx"
	"cellhive/internal/objectstore"
	"cellhive/internal/restore"
	_ "github.com/mattn/go-sqlite3"
)

const Retention = 30 * 24 * time.Hour

var ErrNotFound = errors.New("pitr: no published point in window")
var ErrConflict = errors.New("pitr: conflicting publication")

type Point struct {
	Bookmark string    `json:"bookmark"`
	TXID     uint64    `json:"txid"`
	Time     time.Time `json:"time"`
}
type Archive struct {
	objects *objectstore.Objects
	now     func() time.Time
}

func New(b bucket.Bucket) *Archive {
	return &Archive{objectstore.NewOwned(b, objectstore.PrefixPITR, objectstore.OwnerPITR), time.Now}
}

// Writer is the physical owner identity authorized to advance a D1 archive.
type Writer struct {
	Epoch   uint64
	Session string
}

type head struct {
	Writer
	Latest        string
	InheritedFrom *Writer
	Pending       string `json:",omitempty"`
}

func (h head) confirmedWriter() Writer {
	if h.InheritedFrom != nil {
		return *h.InheritedFrom
	}
	return h.Writer
}

type manifest struct {
	Scope     string
	Previous  string
	TXID      uint64
	Time      time.Time
	Blobs     []string
	Image     string
	Sequence  uint64      `json:",omitempty"`
	Ancestors []pointLink `json:",omitempty"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
func validDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
func scopeDir(scope cell.Scope) (string, error) {
	if err := scope.Validate(); err != nil {
		return "", err
	}
	if scope.Class != "__d1__" {
		if _, _, err := cell.NativeDOIdentity(scope); err != nil {
			return "", err
		}
	}
	return objectstore.PrefixPITR + digest([]byte(scope.String())) + "/", nil
}

func (a *Archive) readHead(ctx context.Context, dir string) (head, string, error) {
	raw, tag, err := a.objects.GetVersion(ctx, dir+"head.json")
	if errors.Is(err, bucket.ErrNotFound) {
		return head{}, "", nil
	}
	if err != nil {
		return head{}, "", err
	}
	var h head
	if err = json.Unmarshal(raw, &h); err != nil {
		return h, "", err
	}
	if (h.Latest != "" && !validDigest(h.Latest)) || h.Epoch == 0 || h.Session == "" || tag == "" {
		return h, "", errors.New("pitr: invalid head")
	}
	return h, tag, nil
}

func (a *Archive) writeHead(ctx context.Context, dir string, h head, version string) (string, error) {
	raw, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	if version == "" {
		return a.objects.ConditionalCreate(ctx, dir+"head.json", raw)
	}
	return a.objects.CAS(ctx, dir+"head.json", raw, version)
}

func (a *Archive) store(ctx context.Context, key string, data []byte) error {
	_, err := a.objects.ConditionalCreate(ctx, key, data)
	if !errors.Is(err, bucket.ErrPrecondition) {
		return err
	}
	found, err := a.objects.Get(ctx, key)
	if err != nil {
		return err
	}
	if !bytes.Equal(found, data) {
		return errors.New("pitr: immutable object differs")
	}
	return nil
}
func (a *Archive) readManifest(ctx context.Context, dir, id string) (manifest, error) {
	var m manifest
	if !validDigest(id) {
		return m, errors.New("pitr: malformed point reference")
	}
	raw, err := a.objects.Get(ctx, dir+"index/"+id+".json")
	if err != nil {
		return m, err
	}
	if digest(raw) != id {
		return m, errors.New("pitr: index checksum mismatch")
	}
	if err = json.Unmarshal(raw, &m); err != nil {
		return m, err
	}
	if dir != objectstore.PrefixPITR+digest([]byte(m.Scope))+"/" || !validDigest(m.Image) || m.TXID == 0 || m.Time.IsZero() || len(m.Blobs) == 0 {
		return m, errors.New("pitr: invalid index")
	}
	if err := m.validateIndex(); err != nil {
		return m, err
	}
	return m, nil
}
func (m manifest) point(id string) Point { return Point{id, m.TXID, m.Time} }

// imageDigest compares all restored SQLite pages, independently of LTX packaging.
// The SQLite locking page, when present, is always a fixed zero-filled hole.
func imageDigest(ctx context.Context, ix *restore.PageIndex) (string, error) {
	sum := sha256.New()
	for pg := uint64(1); pg <= uint64(ix.Commit); pg++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if pg == 0x40000000/uint64(ix.PageSize)+1 {
			sum.Write(make([]byte, ix.PageSize))
			continue
		}
		data, err := ix.Page(uint32(pg))
		if err != nil {
			return "", err
		}
		sum.Write(data)
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// publish stages immutable content before handing the candidate to the
// owner-authorized projection path.
func (a *Archive) publish(ctx context.Context, scope cell.Scope, writer Writer, raws [][]byte, cutTime time.Time, confirm func(context.Context, string, string, head) error) (Point, error) {
	if writer.Epoch == 0 || writer.Session == "" {
		return Point{}, errors.New("pitr: invalid writer authority")
	}
	dir, err := scopeDir(scope)
	if err != nil {
		return Point{}, err
	}
	if cutTime.IsZero() || cutTime.After(a.now()) {
		return Point{}, errors.New("pitr: invalid cut time")
	}
	h, tag, err := a.readHead(ctx, dir)
	if err != nil {
		return Point{}, err
	}
	if writer.Epoch < h.Epoch || writer.Epoch == h.Epoch && writer.Session != h.Session {
		return Point{}, ErrConflict
	}
	var prev manifest
	if h.Latest != "" {
		prev, err = a.readManifest(ctx, dir, h.Latest)
		if err != nil {
			return Point{}, err
		}
		if len(raws) == 0 {
			return Point{}, errors.New("pitr: empty input")
		}
		first, err := ltx.ParseNativeHeader(raws[0])
		if err != nil {
			return Point{}, err
		}
		if writer == h.confirmedWriter() && !first.IsSnapshot() && first.MinTXID-1 == prev.TXID {
			end := prev.TXID
			for _, r := range raws {
				header, err := ltx.ParseNativeHeader(r)
				if err != nil {
					return Point{}, err
				}
				if header.IsSnapshot() || header.MinTXID-1 != end {
					return Point{}, fmt.Errorf("%w: incremental gap", ErrConflict)
				}
				end = header.MaxTXID
			}
			archived, err := a.loadBlobs(ctx, dir, prev)
			if err != nil {
				return Point{}, err
			}
			raws = append(archived, raws...)
		} else if err := provePredecessor(ctx, raws, prev); err != nil {
			return Point{}, err
		}
	}
	cut, err := restore.IndexChain(raws)
	if err != nil {
		return Point{}, err
	}
	if cut.Watermark < prev.TXID || cut.Watermark > prev.TXID && cutTime.Before(prev.Time) {
		return Point{}, ErrConflict
	}
	point := prev.point(h.Latest)
	floor := a.now().Add(-Retention)
	refresh := prev.Time.Before(floor) && !cutTime.Before(floor)
	if cut.Watermark != prev.TXID || refresh {
		fingerprint, err := imageDigest(ctx, cut)
		if err != nil {
			return Point{}, err
		}
		m := manifest{Scope: scope.String(), Previous: h.Latest, TXID: cut.Watermark, Time: cutTime.UTC(), Image: fingerprint}
		inherited := make(map[string]bool, len(prev.Blobs))
		for _, id := range prev.Blobs {
			inherited[id] = true
		}
		// Cap the independent recovery plan. Older manifests still pin their own inputs.
		if len(raws) > 64 {
			raws, err = restore.Compact(raws)
			if err != nil {
				return Point{}, err
			}
		}
		for _, r := range raws {
			id := digest(r)
			if !inherited[id] {
				if err = a.store(ctx, dir+"data/"+id+".ltx", r); err != nil {
					return Point{}, err
				}
			}
			m.Blobs = append(m.Blobs, id)
		}
		if err := a.indexPoint(ctx, dir, &m, prev); err != nil {
			return Point{}, err
		}
		raw, err := json.Marshal(m)
		if err != nil {
			return Point{}, err
		}
		id := digest(raw)
		if err = a.store(ctx, dir+"index/"+id+".json", raw); err != nil {
			return Point{}, err
		}
		point = m.point(id)
	}
	if err := confirm(ctx, dir, tag, head{Writer: writer, Latest: point.Bookmark}); err != nil {
		return Point{}, err
	}
	return point, nil
}

func provePredecessor(ctx context.Context, raws [][]byte, prev manifest) error {
	var prefix [][]byte
	for _, r := range raws {
		header, err := ltx.ParseNativeHeader(r)
		if err != nil {
			return err
		}
		if header.MaxTXID <= prev.TXID {
			prefix = append(prefix, r)
		} else if header.MinTXID <= prev.TXID {
			return fmt.Errorf("%w: segment straddles predecessor", ErrConflict)
		}
	}
	proof, err := restore.IndexChain(prefix)
	if err != nil || proof.Watermark != prev.TXID {
		return fmt.Errorf("%w: missing predecessor", ErrConflict)
	}
	fingerprint, err := imageDigest(ctx, proof)
	if err != nil {
		return err
	}
	if fingerprint != prev.Image {
		return fmt.Errorf("%w: predecessor image differs", ErrConflict)
	}
	return nil
}

// Enabled checks the durable archive head without reading the recovery index.
func (a *Archive) Enabled(ctx context.Context, scope cell.Scope) (bool, error) {
	dir, err := scopeDir(scope)
	if err != nil {
		return false, err
	}
	h, _, err := a.readHead(ctx, dir)
	return h.Latest != "", err
}

// Cursor returns the latest durable archive cut, including a point outside the
// user-visible recovery window, so an idle database can resume publication.
func (a *Archive) Cursor(ctx context.Context, scope cell.Scope) (Point, Writer, error) {
	dir, err := scopeDir(scope)
	if err != nil {
		return Point{}, Writer{}, err
	}
	h, _, err := a.readHead(ctx, dir)
	if err != nil {
		return Point{}, Writer{}, err
	}
	if h.Latest == "" {
		return Point{}, Writer{}, ErrNotFound
	}
	m, err := a.readManifest(ctx, dir, h.Latest)
	if err != nil {
		return Point{}, Writer{}, err
	}
	return m.point(h.Latest), h.confirmedWriter(), nil
}

func (a *Archive) Restore(ctx context.Context, scope cell.Scope, id, dest string) error {
	dir, err := scopeDir(scope)
	if err != nil {
		return err
	}
	m, err := a.lookup(ctx, scope, id)
	if err != nil {
		return err
	}
	raws, err := a.loadBlobs(ctx, dir, m)
	if err != nil {
		return err
	}
	return applyArchiveImage(ctx, dest, m.TXID, raws)
}

// ErrRestoreBudget means the published chain exceeds the interactive export budget.
var ErrRestoreBudget = errors.New("pitr: archive exceeds the interactive restore budget")

// RestoreBounded checks the cumulative encoded bytes and each image's page
// count before creating a local SQLite file for an interactive download.
func (a *Archive) RestoreBounded(ctx context.Context, scope cell.Scope, id, dest string, maxImage, maxChain int64) error {
	dir, err := scopeDir(scope)
	if err != nil {
		return err
	}
	m, err := a.lookup(ctx, scope, id)
	if err != nil {
		return err
	}
	raws := make([][]byte, 0, len(m.Blobs))
	for _, ref := range m.Blobs {
		if !validDigest(ref) {
			return errors.New("pitr: invalid data reference")
		}
		key := dir + "data/" + ref + ".ltx"
		size, _, err := a.objects.Stat(ctx, key)
		if err != nil {
			return err
		}
		if size <= 0 || size > maxChain {
			return ErrRestoreBudget
		}
		raw, _, err := a.objects.RangedGet(ctx, key, 0, size)
		if err != nil {
			return err
		}
		if int64(len(raw)) != size || digest(raw) != ref {
			return errors.New("pitr: data checksum mismatch")
		}
		header, err := ltx.ParseNativeHeader(raw)
		if err != nil {
			return err
		}
		if int64(header.PageSize)*int64(header.Commit) > maxImage {
			return ErrRestoreBudget
		}
		raws = append(raws, raw)
		maxChain -= size
	}
	return applyArchiveImage(ctx, dest, m.TXID, raws)
}

func applyArchiveImage(ctx context.Context, dest string, txid uint64, raws [][]byte) error {
	_, err := restore.ApplyFileWithFinalize(dest, raws, func(path string, tx uint64) error {
		if tx != txid {
			return errors.New("pitr: restored watermark differs")
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		u := url.URL{Scheme: "file", Path: abs, RawQuery: "mode=ro&immutable=1"}
		db, err := sql.Open("sqlite3", u.String())
		if err != nil {
			return err
		}
		defer db.Close()
		var result string
		if err = db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result); err != nil {
			return err
		}
		if result != "ok" {
			return fmt.Errorf("pitr: integrity_check: %s", result)
		}
		return nil
	})
	return err
}

func (a *Archive) loadBlobs(ctx context.Context, dir string, m manifest) ([][]byte, error) {
	raws := make([][]byte, 0, len(m.Blobs))
	for _, ref := range m.Blobs {
		if !validDigest(ref) {
			return nil, errors.New("pitr: invalid data reference")
		}
		raw, err := a.objects.Get(ctx, dir+"data/"+ref+".ltx")
		if err != nil {
			return nil, err
		}
		if digest(raw) != ref {
			return nil, errors.New("pitr: data checksum mismatch")
		}
		raws = append(raws, raw)
	}
	return raws, nil
}
