package server

import (
	"errors"
	"net/http"
	"strconv"

	"cellhive/internal/bucket"
	"cellhive/internal/r2"
)

func (s *Server) handleDashboardR2Get(w http.ResponseWriter, r *http.Request) {
	if !s.requireR2(w) {
		return
	}
	q := r.URL.Query()
	ns, bucketName, key := s.scopeNS(r), q.Get("bucket"), q.Get("key")
	condition, err := r2Condition(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "r2_condition_failed", err.Error())
		return
	}

	v, err := s.R2.OpenDashboard(r.Context(), ns, bucketName, key)
	if err != nil {
		if errors.Is(err, bucket.ErrNotFound) {
			if !r2ConditionMatches(condition, false, "") {
				w.WriteHeader(http.StatusNotModified)
				return
			}
			writeErr(w, http.StatusNotFound, "not_found", "object not found")
		} else {
			writeErr(w, http.StatusInternalServerError, "r2_get_failed", err.Error())
		}
		return
	}
	if !r2ConditionMatches(condition, true, v.ETag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("etag", v.ETag)
	if q.Get("head") == "1" {
		writeR2MetaHeader(w, v.Metadata)
		writeJSON(w, http.StatusOK, r2ObjectJSON(key, v.ETag, v.Size, v.Metadata))
		return
	}
	const dashboardDownloadLimit = 64 << 20
	if value := r.Header.Get("Range"); value != "" {
		off, length, ok := parseRange(value)
		if !ok || length <= 0 || length > 8<<20 || off >= v.Size {
			w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(v.Size, 10))
			writeErr(w, http.StatusRequestedRangeNotSatisfiable, "invalid_range", "preview range exceeds 8 MiB")
			return
		}
		data, err := v.GetPreviewRange(r.Context(), off, length)
		if errors.Is(err, r2.ErrPreviewUnavailable) {
			writeErr(w, http.StatusUnprocessableEntity, "r2_preview_unavailable", "A bounded preview is unavailable for this migrated object. Download the object to inspect it.")
			return
		}
		if err == nil && len(data) == 0 {
			w.Header().Set("content-range", "bytes */"+strconv.FormatInt(v.Size, 10))
			writeErr(w, http.StatusRequestedRangeNotSatisfiable, "invalid_range", "range is outside the object")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "r2_get_failed", err.Error())
			return
		}
		w.Header().Set("content-range", "bytes "+strconv.FormatInt(off, 10)+"-"+strconv.FormatInt(off+int64(len(data))-1, 10)+"/"+strconv.FormatInt(v.Size, 10))
		w.Header().Set("content-type", "application/octet-stream")
		writeR2MetaHeader(w, v.Metadata)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
		return
	}
	data, err := v.GetBounded(r.Context(), dashboardDownloadLimit)
	if errors.Is(err, r2.ErrDownloadTooLarge) {
		writeErr(w, http.StatusRequestEntityTooLarge, "r2_download_too_large", "This object exceeds the 64 MiB Dashboard download limit.")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "r2_get_failed", err.Error())
		return
	}
	w.Header().Set("content-length", strconv.Itoa(len(data)))
	w.Header().Set("content-type", "application/octet-stream")
	writeR2MetaHeader(w, v.Metadata)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
