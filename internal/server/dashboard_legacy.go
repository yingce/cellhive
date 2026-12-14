//go:build !cellhive_dashboard

package server

import "net/http"

func (s *Server) registerAdminUI(mux *http.ServeMux) {
	mux.HandleFunc("GET /admin", s.adminAuth(s.handleAdminUI))
}
