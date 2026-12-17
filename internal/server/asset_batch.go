package server

import (
	"archive/zip"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"net/http"
	"strings"

	"cellhive/internal/artifacts"
	"cellhive/internal/control"
)

const batchLimit = 64 << 20

var errInvalidBatch = errors.New("invalid asset batch")

// The wire archive has a flat layout. File names are digests, never paths
// to extract on disk. STORE permits bounded reads without inflating user data.
func parseAssetBatch(raw []byte, ns, worker, token string) (map[string]artifacts.File, map[string][]byte, error) {
	z, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil || len(z.File) > 129 {
		return nil, nil, errInvalidBatch
	}
	blobs := map[string][]byte{}
	var files map[string]artifacts.File
	var total uint64
	for _, entry := range z.File {
		if entry.Method != zip.Store || entry.Flags&1 != 0 || !entry.Mode().IsRegular() || entry.UncompressedSize64 > batchLimit || entry.CompressedSize64 != entry.UncompressedSize64 {
			return nil, nil, errInvalidBatch
		}
		total += entry.UncompressedSize64
		if total > batchLimit+(1<<20) {
			return nil, nil, errInvalidBatch
		}
		offset, err := entry.DataOffset()
		if err != nil || offset < 0 || offset > int64(len(raw))-int64(entry.UncompressedSize64) {
			return nil, nil, errInvalidBatch
		}
		data := raw[offset : offset+int64(entry.UncompressedSize64)]
		if crc32.ChecksumIEEE(data) != entry.CRC32 {
			return nil, nil, errInvalidBatch
		}
		if entry.Name == "batch.json" {
			if files != nil || len(data) > 1<<20 || json.Unmarshal(data, &files) != nil || len(files) == 0 || len(files) > 128 {
				return nil, nil, errInvalidBatch
			}
		} else {
			if _, dup := blobs[entry.Name]; dup || artifacts.Hash(data) != entry.Name {
				return nil, nil, errInvalidBatch
			}
			blobs[entry.Name] = data
		}
	}
	if files == nil {
		return nil, nil, errInvalidBatch
	}
	var size int64
	used := map[string]bool{}
	for path, f := range files {
		if _, err := artifacts.AssetKey(ns, worker, token, path); err != nil || path != strings.TrimSpace(path) || strings.Contains(path, "\\") || f.Size < 0 || f.Size > batchLimit || len(f.SHA256) != 64 {
			return nil, nil, errInvalidBatch
		}
		if _, err := hex.DecodeString(f.SHA256); err != nil {
			return nil, nil, errInvalidBatch
		}
		size += f.Size
		if size > batchLimit {
			return nil, nil, errInvalidBatch
		}
		if data, ok := blobs[f.SHA256]; ok {
			if int64(len(data)) != f.Size {
				return nil, nil, errInvalidBatch
			}
			used[f.SHA256] = true
		}
	}
	if len(used) != len(blobs) {
		return nil, nil, errInvalidBatch
	}
	return files, blobs, nil
}

func (s *Server) handleAssetBatch(w http.ResponseWriter, r *http.Request) {
	if !s.requireControl(w) || s.forwardOrClaim(w, r, control.Scope(), nil) {
		return
	}
	q := r.URL.Query()
	ns, worker, token := q.Get("namespace"), q.Get("worker"), q.Get("token")
	if !s.authorizeNS(w, r, ns) {
		return
	}
	if _, err := hex.DecodeString(token); err != nil || len(token) != 64 || worker == "" || ns == "" {
		writeErr(w, 400, "invalid_batch", "invalid asset target")
		return
	}
	st := s.artifactStore()
	if st == nil {
		writeErr(w, 503, "no_bucket", "object store unavailable")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, batchLimit+(2<<20)))
	if err != nil {
		writeErr(w, 400, "invalid_batch", "invalid archive")
		return
	}
	files, blobs, err := parseAssetBatch(raw, ns, worker, token)
	if err != nil {
		writeErr(w, 400, "invalid_batch", err.Error())
		return
	}
	ctx := r.Context()
	prior, manifest, err := s.Control.ActiveAssetManifest(ctx, ns, worker)
	if err != nil {
		writeErr(w, 500, "manifest_failed", "cannot read active manifest")
		return
	}
	sources := map[artifacts.File]string{}
	for path, f := range manifest {
		sources[f] = path
	}
	for _, f := range files {
		if _, ok := blobs[f.SHA256]; !ok && sources[f] == "" {
			writeErr(w, 409, "asset_base_changed", "asset unavailable")
			return
		}
	}
	err = artifacts.ForEachAsset(ctx, files, func(path string, f artifacts.File) error {
		data, ok := blobs[f.SHA256]
		if !ok {
			var err error
			data, err = st.GetAsset(ctx, ns, worker, prior, sources[f])
			if err != nil || int64(len(data)) != f.Size || artifacts.Hash(data) != f.SHA256 {
				return errInvalidBatch
			}
		}
		_, err := st.PutAssetAt(ctx, ns, worker, token, path, data)
		return err
	})
	if err != nil {
		writeErr(w, 503, "asset_batch_failed", "could not stage complete asset batch")
		return
	}
	writeJSON(w, 200, map[string]any{"token": token, "count": len(files), "uploaded": len(blobs)})
}
