// Package metrics exposes Prometheus instrumentation for the Tuitio backend.
//
// A dedicated registry is used (rather than the process-wide default) so the
// collectors can be exercised by unit tests without colliding with the global
// default registry or triggering duplicate-registration panics.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds Tuitio's collectors. It is intentionally not the global
// default registry so tests can scrape it in isolation.
var Registry = prometheus.NewRegistry()

var (
	indexerLag = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "tuitio_indexer_lag_ledgers",
		Help: "How many ledgers the indexer is behind the network tip.",
	})
	indexerLastProgress = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "tuitio_indexer_last_progress_unix_seconds",
		Help: "Unix time of the indexer's last recorded progress, or 0 if never.",
	})
	httpInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "tuitio_http_requests_in_flight",
		Help: "Number of API requests currently being handled.",
	})
	httpRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tuitio_http_requests_total",
		Help: "Total number of API requests handled, labelled by method and status code.",
	}, []string{"method", "code"})
	indexerGaps = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tuitio_indexer_gaps_total",
		Help: "Ledger-range gaps the indexer detected, labelled by how they were resolved.",
	}, []string{"outcome"})
	indexerGapLedgers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "tuitio_indexer_gap_ledgers",
		Help: "Ledgers missing from the read model in the most recent detected gap.",
	})
	httpTimeouts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tuitio_http_request_timeouts_total",
		Help: "Requests that exceeded their category budget and were answered with 504, by category.",
	}, []string{"category"})
	httpRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tuitio_http_request_duration_seconds",
		Help:    "API request latency in seconds, labelled by method and status code.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
	}, []string{"method", "code"})
)

func init() {
	Registry.MustRegister(
		indexerLag,
		indexerLastProgress,
		httpInFlight,
		httpRequestsTotal,
		httpRequestDuration,
		// Go runtime and process collectors: goroutine count, GC pause/heap
		// stats, and process CPU/memory/fd usage. Without these a goroutine
		// leak or GC pressure building up in production is invisible until it
		// causes an outage; with them it shows up on the same /metrics scrape
		// as the app's own gauges.
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

// Gap outcome labels. A gap is "recovered" when the targeted backfill read the
// whole missing range, "partial" when it read only part of it, and
// "unrecoverable" when the RPC no longer retains the range at all.
const (
	GapRecovered     = "recovered"
	GapPartial       = "partial"
	GapUnrecoverable = "unrecoverable"
)

// RecordGap counts one detected ledger gap and records its size. It is the
// metric counterpart of the structured gap log line, so an alert can fire on
// silent data loss without parsing logs.
func RecordGap(from, to int64, outcome string) {
	indexerGaps.WithLabelValues(outcome).Inc()
	missing := to - from + 1
	if missing < 0 {
		missing = 0
	}
	indexerGapLedgers.Set(float64(missing))
}

// RecordTimeout counts one request that overran its category budget and was
// answered with 504 Gateway Timeout.
func RecordTimeout(category string) {
	httpTimeouts.WithLabelValues(category).Inc()
}

// SetIndexerLag records how far the indexer is behind. A negative lag (the
// cursor has caught up with or passed the tip) is clamped to zero.
func SetIndexerLag(ledgersBehind int64) {
	if ledgersBehind < 0 {
		ledgersBehind = 0
	}
	indexerLag.Set(float64(ledgersBehind))
}

// RecordIndexerProgress updates the indexer lag and last-progress timestamp
// from the cursor the indexer has reached and the network's latest ledger.
func RecordIndexerProgress(cursor, latest int64) {
	SetIndexerLag(latest - cursor)
	indexerLastProgress.Set(float64(time.Now().Unix()))
}

// Handler returns the Prometheus scrape endpoint handler bound to Registry.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{})
}

// MetricsMiddleware records latency, in-flight count, and totals for every
// request handled by the wrapped handler. The /metrics scrape endpoint is
// passed through untouched so it never measures itself.
func MetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		httpInFlight.Inc()
		defer httpInFlight.Dec()

		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		elapsed := time.Since(start).Seconds()

		code := strconv.Itoa(sw.status)
		httpRequestsTotal.WithLabelValues(r.Method, code).Inc()
		httpRequestDuration.WithLabelValues(r.Method, code).Observe(elapsed)
	})
}

// statusWriter captures the response status code without altering behavior.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// Flush forwards to the underlying writer so streaming handlers keep working
// through this middleware. Wrapping a ResponseWriter hides the optional
// interfaces it implements: a handler that type-asserts w.(http.Flusher) sees
// the wrapper, not the real writer, and a streaming endpoint silently stops
// streaming or refuses to start. statusWriter does not buffer, so there is
// nothing to reconcile before flushing.
func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
