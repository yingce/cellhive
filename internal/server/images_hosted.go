package server

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"cellhive/internal/cell"
	"cellhive/internal/cellstore"
	"cellhive/internal/imageformat"
)

const maxHostedImageBytes = 10_000_000

const hostedSchema = `CREATE TABLE IF NOT EXISTS hosted_images (
  id TEXT PRIMARY KEY, generation TEXT NOT NULL, body BLOB, mime TEXT NOT NULL DEFAULT '',
  created_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL DEFAULT 0,
  options TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS hosted_images_created ON hosted_images(created_ms,id);
CREATE INDEX IF NOT EXISTS hosted_images_expiry ON hosted_images(expires_ms) WHERE body IS NULL;`

type hostedOptions struct {
	ID                string         `json:"id,omitempty"`
	Filename          string         `json:"filename,omitempty"`
	Creator           string         `json:"creator,omitempty"`
	Metadata          map[string]any `json:"metadata,omitempty"`
	RequireSignedURLs *bool          `json:"requireSignedURLs,omitempty"`
	ExpiresIn         int            `json:"expiresIn,omitempty"`
	Variant           string         `json:"variant,omitempty"`
	KeyName           string         `json:"keyName,omitempty"`
}

type hostedImage struct {
	ID                string         `json:"id"`
	Filename          string         `json:"filename,omitempty"`
	Uploaded          string         `json:"uploaded,omitempty"`
	Creator           string         `json:"creator,omitempty"`
	Meta              map[string]any `json:"meta,omitempty"`
	VariantTickets    []string       `json:"variantTickets,omitempty"`
	RequireSignedURLs bool           `json:"requireSignedURLs"`
	Variants          []string       `json:"variants"`
	Draft             bool           `json:"draft,omitempty"`
}

type hostedRow struct {
	id, generation, encoded string
	created, expiry         int64
	draft                   bool
}

type hostedGrant struct {
	Namespace, ID, Generation, Operation, Variant, Key string
	Expires                                            int64
}

type hostedList struct {
	Limit     int    `json:"limit"`
	Cursor    string `json:"cursor"`
	SortOrder string `json:"sortOrder"`
	Creator   string `json:"creator"`
	Filter    struct {
		Metadata map[string]any `json:"metadata"`
	} `json:"filter"`
}

func (s *Server) hostedMetadata(ns string, r hostedRow) (hostedImage, error) {
	var opt hostedOptions
	if err := json.Unmarshal([]byte(r.encoded), &opt); err != nil {
		return hostedImage{}, err
	}
	return s.hostedMetadataFromOptions(ns, r, opt)
}

func (s *Server) hostedMetadataFromOptions(ns string, r hostedRow, opt hostedOptions) (hostedImage, error) {
	m := hostedImage{ID: r.id, Filename: opt.Filename, Creator: opt.Creator, Meta: opt.Metadata,
		Draft: r.draft, RequireSignedURLs: opt.RequireSignedURLs != nil && *opt.RequireSignedURLs,
		Variants: []string{}}
	if !r.draft {
		m.Uploaded = time.UnixMilli(r.created).UTC().Format(time.RFC3339Nano)
		if s.Cfg.BindingSigningKey != "" {
			variants, err := imageformat.ParseVariants(s.Cfg.ImagesVariants)
			if err != nil {
				return hostedImage{}, err
			}
			names := []string{"original"}
			for name := range variants {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				m.VariantTickets = append(m.VariantTickets, s.hostedToken(hostedGrant{
					Namespace: ns, ID: r.id, Generation: r.generation, Operation: "public", Variant: name,
				}))
			}
		}
	}
	return m, nil
}

func hostedContentType(data []byte) string {
	mime := http.DetectContentType(data)
	switch mime {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return mime
	}
	if len(data) >= 16 && bytes.Equal(data[4:8], []byte("ftyp")) {
		switch string(data[8:12]) {
		case "avif", "avis":
			return "image/avif"
		case "heic", "heix", "hevc", "hevx", "msf1":
			return "image/heic"
		}
	}
	if len(data) >= 8 && (string(data[:4]) == "II*\x00" || string(data[:4]) == "MM\x00*") {
		return "image/tiff"
	}
	if imageformat.IsSVG(data) {
		return "image/svg+xml"
	}
	return ""
}

func hostedID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6], b[8] = b[6]&0xf|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func (s *Server) hostedMAC(key, payload string) []byte {
	mac := hmac.New(sha256.New, []byte(s.Cfg.BindingSigningKey))
	_, _ = io.WriteString(mac, "cellhive/hosted-images/v1\x00")
	_, _ = io.WriteString(mac, key+"\x00"+payload)
	return mac.Sum(nil)
}

func (s *Server) hostedToken(g hostedGrant) string {
	data, _ := json.Marshal(g)
	payload := base64.RawURLEncoding.EncodeToString(data)
	return payload + "." + base64.RawURLEncoding.EncodeToString(s.hostedMAC(g.Key, payload))
}

func (s *Server) readHostedGrant(token string) (hostedGrant, bool) {
	var g hostedGrant
	payload, sig, ok := strings.Cut(token, ".")
	if !ok || len(token) > 8192 || s.Cfg.BindingSigningKey == "" {
		return g, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil || json.Unmarshal(raw, &g) != nil || !s.hostedSigningKey(g.Key) {
		return hostedGrant{}, false
	}
	got, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(got, s.hostedMAC(g.Key, payload)) {
		return hostedGrant{}, false
	}
	return g, ((g.Operation == "public" || g.Operation == "deliver") && g.Expires == 0) || time.Now().Unix() < g.Expires
}

func (s *Server) hostedSigningKey(name string) bool {
	return name == "" || name == "default" || slices.Contains(s.Cfg.ImagesSigningKeys, name)
}

func hostedScope(ns string) cell.Scope {
	return cell.Scope{Namespace: ns, Class: "__images__", ID: "hosted"}
}

func readHostedRow(r *sql.Row) (hostedRow, error) {
	var v hostedRow
	err := r.Scan(&v.id, &v.generation, &v.created, &v.expiry, &v.encoded, &v.draft)
	return v, err
}

const hostedColumns = `id,generation,created_ms,expires_ms,options,body IS NULL`

func hostedValidID(id string) bool {
	return id != "" && len(id) <= 1024 && !strings.ContainsRune(id, '\\') && strings.IndexFunc(id, unicode.IsControl) == -1
}

func (s *Server) handleHostedImages(w http.ResponseWriter, r *http.Request) {
	op := r.PathValue("operation")
	ns, id := r.URL.Query().Get("ns"), r.URL.Query().Get("id")
	var grant hostedGrant
	if op == "ticket" {
		var ok bool
		grant, ok = s.readHostedGrant(r.URL.Query().Get("token"))
		if !ok || (r.Method == http.MethodPost && grant.Operation != "direct") ||
			(r.Method == http.MethodGet && grant.Operation != "deliver" && grant.Operation != "public") ||
			(r.Method != http.MethodGet && r.Method != http.MethodPost) {
			writeErr(w, 403, "invalid_image_ticket", "image ticket is invalid or expired")
			return
		}
		ns, id = grant.Namespace, grant.ID
		if r.Method == http.MethodPost {
			op = "complete"
		} else {
			op = "bytes"
		}
	}
	scope := hostedScope(ns)
	if scope.Validate() != nil || (id != "" && !hostedValidID(id)) {
		writeErr(w, 400, "invalid_image_reference", "invalid image namespace or ID")
		return
	}
	switch op {
	case "upload", "direct", "complete", "update", "delete", "details", "bytes", "signed", "list":
	default:
		http.NotFound(w, r)
		return
	}
	mutating := op == "upload" || op == "direct" || op == "complete" || op == "update" || op == "delete"
	requiresPost := mutating || op == "list" || op == "signed"
	if requiresPost && r.Method != http.MethodPost || !requiresPost && r.Method != http.MethodGet {
		writeErr(w, 405, "image_method", "method not allowed")
		return
	}
	if s.Store == nil {
		writeErr(w, 503, "images_unavailable", "hosted image storage unavailable")
		return
	}
	active, err := s.BackgroundControl().AppActive(r.Context(), ns)
	if err != nil {
		writeErr(w, 503, "image_namespace_unavailable", "could not resolve image namespace")
		return
	}
	if !active {
		writeErr(w, 404, "image_namespace_not_found", "image namespace unavailable")
		return
	}
	// The owner must see the same body even when a follower receives the call.
	if s.forwardOrClaim(w, r, scope, nil) {
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		s.captureErr(w, err, "images_unavailable")
		return
	}
	if mutating {
		s.mutateHostedImages(w, r, c, scope, op, id, grant)
		return
	}
	s.readHostedImages(w, r, c, ns, op, id, grant)
}

func (s *Server) mutateHostedImages(w http.ResponseWriter, r *http.Request, c *cellstore.Cell, scope cell.Scope, op, id string, grant hostedGrant) {
	ctx := r.Context()
	var opt hostedOptions
	var body []byte
	var mime string
	switch op {
	case "upload", "complete":
		if op == "upload" {
			if raw := r.Header.Get("X-CellHive-Hosted-Options"); len(raw) > 8<<10 || json.Unmarshal([]byte(raw), &opt) != nil {
				writeErr(w, 400, "invalid_image_options", "invalid upload options")
				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxHostedImageBytes+(64<<10))
		var input io.Reader = r.Body
		if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
			reader, err := r.MultipartReader()
			if err != nil {
				writeErr(w, 400, "invalid_image_upload", "invalid multipart upload")
				return
			}
			part, err := reader.NextPart()
			for err == nil && (part.FormName() != "file" || part.FileName() == "") {
				_ = part.Close()
				part, err = reader.NextPart()
			}
			if err != nil {
				writeErr(w, 400, "invalid_image_upload", "missing file part")
				return
			}
			defer part.Close()
			opt.Filename = part.FileName()
			input = part
		}
		var err error
		body, err = io.ReadAll(io.LimitReader(input, maxHostedImageBytes+1))
		if err != nil || len(body) > maxHostedImageBytes {
			writeErr(w, 413, "image_too_large", "image exceeds upload limits")
			return
		}
		if mime = hostedContentType(body); mime == "" {
			writeErr(w, 422, "invalid_image", "source is not a supported image")
			return
		}
	case "direct", "update":
		if !decodeLimit(w, r, &opt, 8<<10) {
			return
		}
	}
	if raw, _ := json.Marshal(opt.Metadata); len(raw) > 1024 {
		writeErr(w, 400, "invalid_image_metadata", "image metadata exceeds 1024 bytes")
		return
	}
	if op == "direct" && s.Cfg.BindingSigningKey == "" {
		writeErr(w, 503, "images_unavailable", "image signing unavailable")
		return
	}
	if op == "upload" || op == "direct" {
		id = opt.ID
		if id == "" {
			id = hostedID()
		}
	}
	if !hostedValidID(id) {
		writeErr(w, 400, "invalid_image_id", "invalid image ID")
		return
	}
	var saved hostedRow
	var deleted bool
	err := s.capturedWrite(ctx, scope, func() error {
		if _, err := c.DB.ExecContext(ctx, hostedSchema); err != nil {
			return err
		}
		tx, err := c.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		now := time.Now()
		if op == "upload" || op == "direct" {
			if _, err := tx.ExecContext(ctx, `DELETE FROM hosted_images WHERE id IN (
					SELECT id FROM hosted_images WHERE body IS NULL AND expires_ms<=? ORDER BY expires_ms LIMIT 32
				) OR (id=? AND body IS NULL AND expires_ms<=?)`, now.UnixMilli(), id, now.UnixMilli()); err != nil {
				return err
			}
			expiry := int64(0)
			if op == "direct" {
				seconds := opt.ExpiresIn
				if seconds == 0 {
					seconds = 1800
				}
				if seconds < 120 || seconds > 21600 {
					return errHostedInvalidExpiry
				}
				expiry = now.Add(time.Duration(seconds) * time.Second).UnixMilli()
			}
			raw, _ := json.Marshal(opt)
			var payload any
			if op == "upload" {
				payload = body
			}
			result, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO hosted_images(id,generation,body,mime,created_ms,expires_ms,options) VALUES(?,?,?,?,?,?,?)`,
				id, rand.Text(), payload, mime, now.UnixMilli(), expiry, string(raw))
			if err != nil {
				return err
			}
			if count, _ := result.RowsAffected(); count != 1 {
				return errHostedExists
			}
		} else if op == "delete" {
			result, err := tx.ExecContext(ctx, `DELETE FROM hosted_images WHERE id=?`, id)
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			deleted = count == 1
			if err != nil {
				return err
			}
		} else {
			current, err := readHostedRow(tx.QueryRowContext(ctx, `SELECT `+hostedColumns+` FROM hosted_images WHERE id=?`, id))
			if err != nil {
				return err
			}
			var existing hostedOptions
			if err := json.Unmarshal([]byte(current.encoded), &existing); err != nil {
				return err
			}
			if op == "complete" {
				if !current.draft || current.expiry <= now.UnixMilli() || grant.Generation != current.generation {
					return errHostedInvalidTicket
				}
				if opt.Filename != "" {
					existing.Filename = opt.Filename
				}
			} else {
				if opt.Metadata != nil {
					existing.Metadata = opt.Metadata
				}
				if opt.Creator != "" {
					existing.Creator = opt.Creator
				}
				if opt.RequireSignedURLs != nil {
					existing.RequireSignedURLs = opt.RequireSignedURLs
				}
			}
			raw, _ := json.Marshal(existing)
			if op == "complete" {
				_, err = tx.ExecContext(ctx, `UPDATE hosted_images SET body=?,mime=?,created_ms=?,expires_ms=0,options=? WHERE id=?`, body, mime, now.UnixMilli(), string(raw), id)
			} else {
				_, err = tx.ExecContext(ctx, `UPDATE hosted_images SET options=? WHERE id=?`, string(raw), id)
			}
			if err != nil {
				return err
			}
		}
		if op != "delete" {
			var err error
			saved, err = readHostedRow(tx.QueryRowContext(ctx, `SELECT `+hostedColumns+` FROM hosted_images WHERE id=?`, id))
			if err != nil {
				return err
			}
		}
		return tx.Commit()
	})
	switch {
	case errors.Is(err, errHostedExists):
		writeErr(w, 409, "image_exists", "image ID already exists")
	case errors.Is(err, errHostedInvalidExpiry):
		writeErr(w, 400, "invalid_image_expiry", "expiry must be 120 to 21600 seconds")
	case errors.Is(err, errHostedInvalidTicket), errors.Is(err, sql.ErrNoRows):
		writeErr(w, 404, "image_not_found", "hosted image unavailable")
	case err != nil:
		s.captureErr(w, err, "hosted_image_write_failed")
	case op == "delete":
		writeJSON(w, 200, deleted)
	case op == "direct":
		writeJSON(w, 200, map[string]string{"id": id, "token": s.hostedToken(hostedGrant{
			Namespace: scope.Namespace, ID: id, Generation: saved.generation, Operation: "direct", Expires: saved.expiry / 1000,
		})})
	default:
		meta, err := s.hostedMetadata(scope.Namespace, saved)
		if err != nil {
			writeErr(w, 500, "invalid_hosted_image", "stored image metadata unreadable")
			return
		}
		writeJSON(w, 200, meta)
	}
}

var (
	errHostedExists        = errors.New("hosted image exists")
	errHostedInvalidExpiry = errors.New("invalid hosted image expiry")
	errHostedInvalidTicket = errors.New("invalid hosted image upload ticket")
)

func (s *Server) readHostedImages(w http.ResponseWriter, r *http.Request, c *cellstore.Cell, ns, op, id string, grant hostedGrant) {
	ctx := r.Context()
	var schema bool
	if err := c.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='hosted_images')`).Scan(&schema); err != nil {
		s.captureErr(w, err, "image_lookup_failed")
		return
	}
	if op == "list" {
		var list hostedList
		if !decodeLimit(w, r, &list, 8<<10) {
			return
		}
		s.listHostedImages(w, r, c, ns, list, schema)
		return
	}
	if !schema {
		writeErr(w, 404, "image_not_found", "hosted image unavailable")
		return
	}
	if op == "bytes" {
		var body []byte
		var mime string
		err := c.DB.QueryRowContext(ctx, `SELECT body,mime FROM hosted_images WHERE id=? AND body IS NOT NULL AND (?='' OR generation=?)
			AND (?<>'public' OR COALESCE(json_extract(options,'$.requireSignedURLs'),0)=0)`,
			id, grant.Generation, grant.Generation, grant.Operation).Scan(&body, &mime)
		if errors.Is(err, sql.ErrNoRows) {
			writeErr(w, 404, "image_not_found", "hosted image unavailable")
			return
		}
		if err != nil {
			s.captureErr(w, err, "image_lookup_failed")
			return
		}
		if mime == "image/svg+xml" && grant.Generation != "" {
			body, err = imageformat.SanitizeSVG(body)
			if err != nil {
				writeErr(w, 422, "invalid_image", "SVG cannot be safely delivered")
				return
			}
			w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
			w.Header().Set("X-Content-Type-Options", "nosniff")
		}
		w.Header().Set("Content-Type", mime)
		w.Header().Set("Cache-Control", "private, no-store")
		if grant.Variant != "" && grant.Variant != "original" && mime != "image/svg+xml" {
			variants, err := imageformat.ParseVariants(s.Cfg.ImagesVariants)
			spec, ok := variants[grant.Variant]
			if err != nil || !ok {
				writeErr(w, 404, "image_variant_not_found", "image variant unavailable")
				return
			}
			raw, _ := json.Marshal(spec)
			w.Header().Set("X-CellHive-Images-Variant", string(raw))
		}
		_, _ = w.Write(body)
		return
	}
	row, err := readHostedRow(c.DB.QueryRowContext(ctx, `SELECT `+hostedColumns+` FROM hosted_images WHERE id=? AND (body IS NOT NULL OR expires_ms>?)`, id, time.Now().UnixMilli()))
	if errors.Is(err, sql.ErrNoRows) {
		writeErr(w, 404, "image_not_found", "hosted image unavailable")
		return
	}
	if err != nil {
		s.captureErr(w, err, "image_lookup_failed")
		return
	}
	if op == "signed" {
		var opt hostedOptions
		if !decodeLimit(w, r, &opt, 8<<10) {
			return
		}
		if row.draft {
			writeErr(w, 404, "image_not_found", "hosted image unavailable")
			return
		}
		variants, variantsErr := imageformat.ParseVariants(s.Cfg.ImagesVariants)
		_, configured := variants[opt.Variant]
		if variantsErr != nil || (opt.Variant != "original" && !configured) || !s.hostedSigningKey(opt.KeyName) ||
			opt.ExpiresIn < 0 || opt.ExpiresIn > 31536000 || s.Cfg.BindingSigningKey == "" {
			writeErr(w, 400, "invalid_image_delivery", "invalid variant, signing key or expiration")
			return
		}
		expires := int64(0)
		if opt.ExpiresIn > 0 {
			expires = time.Now().Unix() + int64(opt.ExpiresIn)
		}
		writeJSON(w, 200, map[string]string{"token": s.hostedToken(hostedGrant{
			Namespace: ns, ID: id, Generation: row.generation, Operation: "deliver", Variant: opt.Variant, Key: opt.KeyName, Expires: expires,
		})})
		return
	}
	meta, err := s.hostedMetadata(ns, row)
	if err != nil {
		writeErr(w, 500, "invalid_hosted_image", "stored image metadata unreadable")
		return
	}
	writeJSON(w, 200, meta)
}

func (s *Server) listHostedImages(w http.ResponseWriter, r *http.Request, c *cellstore.Cell, ns string, query hostedList, schema bool) {
	images := []hostedImage{}
	if query.Limit == 0 {
		query.Limit = 100
	}
	if query.Limit < 1 || query.Limit > 1000 || !slices.Contains([]string{"", "asc", "desc"}, query.SortOrder) {
		writeErr(w, 400, "invalid_image_list", "invalid limit or sort order")
		return
	}
	if err := validateHostedFilter(query.Filter.Metadata); err != nil {
		writeErr(w, 400, "invalid_image_filter", err.Error())
		return
	}
	if !schema {
		writeJSON(w, 200, map[string]any{"images": images, "listComplete": true})
		return
	}
	order, cmp := "ASC", ">"
	if query.SortOrder == "desc" {
		order, cmp = "DESC", "<"
	}
	cursor := hostedRow{}
	var after bool
	if query.Cursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(query.Cursor)
		var tuple struct {
			Created int64
			ID      string
		}
		if err != nil || json.Unmarshal(b, &tuple) != nil || !hostedValidID(tuple.ID) || tuple.Created < 1 {
			writeErr(w, 400, "invalid_image_cursor", "invalid list cursor")
			return
		}
		cursor.id, cursor.created, after = tuple.ID, tuple.Created, true
	}
	scanLimit := max(100, query.Limit)
	stmt := `SELECT ` + hostedColumns + ` FROM hosted_images`
	args := make([]any, 0, 3)
	if after {
		stmt += ` WHERE (created_ms,id) ` + cmp + ` (?,?)`
		args = append(args, cursor.created, cursor.id)
	}
	stmt += ` ORDER BY created_ms ` + order + `,id ` + order + ` LIMIT ?`
	args = append(args, scanLimit+1)
	rows, err := c.DB.QueryContext(r.Context(), stmt, args...)
	if err != nil {
		s.captureErr(w, err, "image_lookup_failed")
		return
	}
	defer rows.Close()
	more := false
	now := time.Now().UnixMilli()
	for scanned := 0; rows.Next(); scanned++ {
		if scanned == scanLimit || len(images) == query.Limit {
			more = true
			break
		}
		var row hostedRow
		if err := rows.Scan(&row.id, &row.generation, &row.created, &row.expiry, &row.encoded, &row.draft); err != nil {
			s.captureErr(w, err, "image_lookup_failed")
			return
		}
		cursor = row
		if row.draft && row.expiry <= now {
			continue
		}
		var opt hostedOptions
		if err := json.Unmarshal([]byte(row.encoded), &opt); err != nil {
			writeErr(w, 500, "invalid_hosted_image", "stored image metadata unreadable")
			return
		}
		if (query.Creator != "" && opt.Creator != query.Creator) || !hostedMatches(opt.Metadata, query.Filter.Metadata) {
			continue
		}
		meta, err := s.hostedMetadataFromOptions(ns, row, opt)
		if err != nil {
			writeErr(w, 500, "invalid_hosted_image", "stored image metadata unreadable")
			return
		}
		images = append(images, meta)
	}
	if err := rows.Err(); err != nil {
		s.captureErr(w, err, "image_lookup_failed")
		return
	}
	out := map[string]any{"images": images, "listComplete": !more}
	if more {
		raw, _ := json.Marshal(struct {
			Created int64
			ID      string
		}{cursor.created, cursor.id})
		out["cursor"] = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, 200, out)
}

func validateHostedFilter(filter map[string]any) error {
	count := 0
	for key, v := range filter {
		parts := strings.Split(key, ".")
		if len(parts) > 5 {
			return errors.New("image metadata path exceeds five levels")
		}
		for _, part := range parts {
			if part == "" || strings.IndexFunc(part, func(r rune) bool {
				return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_')
			}) != -1 {
				return errors.New("invalid image metadata path")
			}
		}
		checks, ok := v.(map[string]any)
		if !ok {
			checks = map[string]any{"eq": v}
		}
		for op, value := range checks {
			count++
			switch op {
			case "eq":
				switch value.(type) {
				case string, float64, bool:
					continue
				}
			case "gt", "gte", "lt", "lte":
				if _, ok := value.(float64); ok {
					continue
				}
			case "in":
				if list, ok := value.([]any); ok && len(list) > 0 && len(list) <= 10 {
					valid := true
					for _, item := range list {
						switch item := item.(type) {
						case string:
							valid = valid && !strings.ContainsRune(item, '|')
						case float64:
						default:
							valid = false
						}
					}
					if valid {
						continue
					}
				}
			}
			return errors.New("invalid image metadata filter condition")
		}
	}
	if count > 5 {
		return errors.New("image metadata filter exceeds five conditions")
	}
	return nil
}

func hostedMatches(meta, filter map[string]any) bool {
	for key, want := range filter {
		var got any = meta
		var ok bool
		for _, part := range strings.Split(key, ".") {
			obj, mapOK := got.(map[string]any)
			if !mapOK {
				return false
			}
			got, ok = obj[part]
		}
		if !ok {
			return false
		}
		if checks, ok := want.(map[string]any); ok {
			for op, expected := range checks {
				if !hostedMatch(got, op, expected) {
					return false
				}
			}
		} else if !hostedMatch(got, "eq", want) {
			return false
		}
	}
	return true
}

func hostedMatch(got any, op string, expected any) bool {
	switch op {
	case "eq":
		switch v := got.(type) {
		case string:
			x, ok := expected.(string)
			return ok && x == v
		case float64:
			x, ok := expected.(float64)
			return ok && x == v
		case bool:
			x, ok := expected.(bool)
			return ok && x == v
		}
	case "in":
		values, ok := expected.([]any)
		return ok && slices.ContainsFunc(values, func(v any) bool { return hostedMatch(got, "eq", v) })
	case "gt", "gte", "lt", "lte":
		v, ok := got.(float64)
		x, other := expected.(float64)
		if ok && other {
			return op == "gt" && v > x || op == "gte" && v >= x || op == "lt" && v < x || op == "lte" && v <= x
		}
	}
	return false
}
