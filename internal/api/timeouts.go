package api

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/tetedu/tuitio-backend/internal/metrics"
)

const (
	defaultRequestTimeout = 15 * time.Second
	maxRequestBodyBytes   = 1 << 20
)

func (s *Server) Routes() http.Handler {
	handler := maxRequestBodyMiddleware(s.routesMux())
	handler = s.timeoutMiddleware(handler)
	handler = s.rateLimit(handler)
	return metrics.MetricsMiddleware(handler)
}

// rateLimit wraps the handler in a per-client token bucket when rate limiting
// has been enabled via WithRateLimit; otherwise it is a no-op so the default
// deployment is unthrottled.
func (s *Server) rateLimit(next http.Handler) http.Handler {
	if s.rateLimitPerMinute <= 0 {
		return next
	}
	return newRateLimitMiddleware(s.rateLimitPerMinute, s.rateLimitBurst, next)
}

func maxRequestBodyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil {
			next.ServeHTTP(w, r)
			return
		}
		// Admin routes enforce their own body cap inside the audit wrapper so
		// that an oversized request is still recorded in the audit trail. Let
		// them read the body themselves instead of rejecting it here first.
		if strings.HasPrefix(r.URL.Path, "/api/admin/") {
			next.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			slog.Default().WarnContext(r.Context(), "read request body", "error", err)
			writeError(w, http.StatusBadRequest, "could not read request body")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		next.ServeHTTP(w, r)
	})
}
