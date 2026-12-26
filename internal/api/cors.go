package api

import (
	"net/http"
	"strings"
)

// corsMiddleware handles cross-origin requests from configured origins.
// With no ALLOWED_ORIGINS set, no CORS headers are emitted and browsers
// treat the API as same-origin only.
type corsMiddleware struct {
	allowed map[string]bool
	next    http.Handler
}

func newCORSMiddleware(origins []string, next http.Handler) *corsMiddleware {
	allowed := make(map[string]bool, len(origins))
	for _, o := range origins {
		allowed[strings.TrimSpace(o)] = true
	}
	return &corsMiddleware{allowed: allowed, next: next}
}

func (m *corsMiddleware) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin != "" && m.allowed[origin] {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Request-Id")
		w.Header().Set("Access-Control-Expose-Headers", "X-Request-Id")
		w.Header().Set("Access-Control-Max-Age", "86400")
	}
	if r.Method == http.MethodOptions {
		// Preflight: answer only for allowed origins; everything else gets
		// the browser's default rejection.
		if origin != "" && m.allowed[origin] {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeError(w, http.StatusForbidden, "origin not allowed")
		return
	}
	m.next.ServeHTTP(w, r)
}

// RoutesWithCORS wraps the mux with request-id assignment, structured request
// logging, CORS handling, gzip compression and short-lived ETag caching for the
// given allowed origins. The request-id middleware is outermost so the id is on the context
// for everything inside it. maxAge is optional; when omitted the default of
// defaultCacheMaxAge seconds applies.
func (s *Server) RoutesWithCORS(origins []string, maxAge ...int) http.Handler {
	return NewHandler(s, origins, maxAge...)
}

// NewHandler assembles the HTTP handler stack used by the API commands.
// maxAge is optional; when omitted the default of defaultCacheMaxAge applies.
func NewHandler(s *Server, origins []string, maxAge ...int) http.Handler {
	age := defaultCacheMaxAge
	if len(maxAge) > 0 {
		age = maxAge[0]
	}
	var handler http.Handler = newCORSMiddleware(origins, newCacheMiddleware(age, s.Routes()))
	// Auth sits inside request-id/logging (so a rejected request is still
	// logged) but outside CORS and the cache, so a conditional request can
	// never receive a 304 for an endpoint it is not allowed to read.
	handler = s.AuthMiddleware(handler)
	handler = s.SecurityHeadersMiddleware(handler)
	handler = s.LoggingMiddleware(handler)
	handler = s.RequestIDMiddleware(handler)
	return handler
}
