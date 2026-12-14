//go:build cellhive_dashboard

package server

import (
	"crypto/rand"
	"encoding/hex"
	"io"
	"io/fs"
	"net/http"
	"strings"

	"cellhive/internal/dashboard"
)

func (s *Server) registerAdminUI(mux *http.ServeMux) {
	assets := dashboard.Assets()
	files := http.StripPrefix("/admin/", http.FileServerFS(assets))
	mux.HandleFunc("GET /admin", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin/", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("GET /admin/assets/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		files.ServeHTTP(w, r)
	})
	index, err := fs.ReadFile(assets, "index.html")
	if err != nil {
		panic(err)
	}
	shell := func(w http.ResponseWriter, r *http.Request) {
		var nonceBytes [16]byte
		rand.Read(nonceBytes[:])
		nonce := hex.EncodeToString(nonceBytes[:])
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'nonce-"+nonce+"'; style-src-attr 'unsafe-inline'; img-src 'self' blob:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, strings.Replace(string(index), "</head>", `<meta name="editor-style-nonce" content="`+nonce+`"></head>`, 1))
	}
	mux.HandleFunc("GET /admin/{$}", shell)
	mux.HandleFunc("GET /admin/namespaces/{path...}", shell)
}
