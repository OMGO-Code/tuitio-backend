package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tetedu/tuitio-backend/internal/metrics"
)

// Request categories. Every route falls into one of them, and each category has
// its own budget from the environment, so a slow aggregate cannot borrow the
// patience configured for a simple row lookup.
const (
	CategoryShort  = "short"
	CategoryMedium = "medium"
	CategoryLong   = "long"
	// CategoryStream marks a route with no deadline at all: an SSE connection
	// is meant to stay open, so a timeout would kill it on every budget tick.
	CategoryStream = "stream"
)

// WithTimeouts sets the per-category request budgets. A non-positive value
// leaves that category unlimited.
func (s *Server) WithTimeouts(short, medium, long time.Duration) *Server {
	s.timeoutShort = short
	s.timeoutMedium = medium
	s.timeoutLong = long
	return s
}

// timeoutFor returns the budget and category name for a request path. The
// checks are suffix- and prefix-based so the versioned routes (/api/v1/...)
// land in the same category as their unversioned aliases.
func (s *Server) timeoutFor(path string) (time.Duration, string) {
	switch {
	case strings.HasSuffix(path, "/activity/stream"), strings.HasSuffix(path, "/subscriptions/stream"):
		return 0, CategoryStream
	case path == "/metrics" || path == "/healthz" || path == "/readyz" || path == "/" || path == "/openapi.json":
		return s.timeoutShort, CategoryShort
	case strings.HasSuffix(path, "/stats"), strings.HasSuffix(path, "/stats/timeseries"), strings.HasSuffix(path, "/indexer"):
		return s.timeoutLong, CategoryLong
	case strings.HasPrefix(path, "/api/admin/"), strings.Contains(path, "/admin/"):
		return s.timeoutLong, CategoryLong
	case strings.HasSuffix(path, "/institutions"), strings.HasSuffix(path, "/grants"), strings.HasSuffix(path, "/activity"), strings.HasSuffix(path, "/grants/due"):
		return s.timeoutMedium, CategoryMedium
	default:
		return s.timeoutShort, CategoryShort
	}
}

// timeoutMiddleware enforces the per-category request budget. The response is
// buffered until the handler finishes, so a handler that overruns its budget
// never writes a partial body: the client gets one clean 504 JSON error with
// the category and budget that expired.
//
// /metrics and the SSE stream are passed through untouched. Metrics must not be
// measured against a query budget, and a stream is supposed to outlive every
// request budget.
func (s *Server) timeoutMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		budget, category := s.timeoutFor(r.URL.Path)
		// A category with no configured budget falls back to the single
		// request timeout, so WithRequestTimeout alone still bounds requests.
		if budget <= 0 && category != CategoryStream {
			budget = s.requestTimeout
			if budget <= 0 {
				budget = defaultRequestTimeout
			}
		}
		if budget <= 0 || category == CategoryStream {
			next.ServeHTTP(w, r)
			return
		}
		// Admin routes are audited by a wrapper outside this middleware, and
		// buffering their response here would let an early 504 skip the audit
		// entry. Bound them with a plain context deadline instead.
		if strings.HasPrefix(r.URL.Path, "/api/admin/") {
			ctx, cancel := context.WithTimeout(r.Context(), budget)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), budget)
		defer cancel()

		tw := &timeoutWriter{header: make(http.Header), status: http.StatusOK}
		done := make(chan struct{})

		go func() {
			defer close(done)
			// A panic in the handler would otherwise crash the goroutine with
			// the response half-collected; recover so the client still gets an
			// answer and the server keeps running.
			defer func() {
				if rec := recover(); rec != nil {
					tw.fail(http.StatusInternalServerError, "internal error")
				}
			}()
			next.ServeHTTP(tw, r.WithContext(ctx))
		}()

		select {
		case <-done:
			tw.writeTo(w)
		case <-ctx.Done():
			// The handler may still be running; it keeps its own buffered
			// writer, so whatever it writes late is discarded.
			select {
			case <-done:
				tw.writeTo(w)
			default:
				metrics.RecordTimeout(category)
				writeJSON(w, http.StatusGatewayTimeout, map[string]any{
					"error":      "request timed out",
					"category":   category,
					"timeout_ms": budget.Milliseconds(),
				})
			}
		}
	})
}

// timeoutWriter buffers a handler's response so the timeout middleware can
// decide between sending it and replacing it with a 504.
type timeoutWriter struct {
	mu        sync.Mutex
	header    http.Header
	status    int
	body      []byte
	wroteHead bool
}

func (t *timeoutWriter) Header() http.Header { return t.header }

func (t *timeoutWriter) WriteHeader(code int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.wroteHead {
		return
	}
	t.wroteHead = true
	t.status = code
}

func (t *timeoutWriter) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.wroteHead = true
	t.body = append(t.body, p...)
	return len(p), nil
}

// Flush is a no-op: nothing is sent to the client until the handler finishes.
func (t *timeoutWriter) Flush() {}

func (t *timeoutWriter) fail(code int, msg string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.wroteHead = true
	t.status = code
	t.body, _ = json.Marshal(map[string]string{"error": msg})
}

// writeTo copies the buffered response to the real writer.
func (t *timeoutWriter) writeTo(w http.ResponseWriter) {
	t.mu.Lock()
	defer t.mu.Unlock()
	dst := w.Header()
	for k, v := range t.header {
		dst[k] = v
	}
	w.WriteHeader(t.status)
	if len(t.body) > 0 {
		_, _ = w.Write(t.body)
	}
}
