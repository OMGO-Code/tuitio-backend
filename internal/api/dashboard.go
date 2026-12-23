package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/tetedu/tuitio-backend/internal/store"
	"github.com/tetedu/tuitio-backend/internal/webhook"
)

// reconcileMaxFresh is how old the last reconciliation pass may be before the
// dashboard calls it stale. Reconciliation is a safety net, not a fast path, so
// a daily cadence is healthy.
const reconcileMaxFresh = 24 * time.Hour

// rpcProber is the small slice of the RPC client the dashboard needs. Keeping it
// an interface means the API package does not import the RPC client, and tests
// can supply a stub.
type rpcProber interface {
	LatestLedger(ctx context.Context) (uint32, error)
}

// SetProber attaches the RPC client the health dashboard probes. Without it the
// dashboard reports RPC reachability as unknown.
func (s *Server) SetProber(p rpcProber) *Server {
	s.prober = p
	return s
}

// SetWebhookQueue attaches the outbound webhook queue so the dashboard can
// report its depth and delivery counters.
func (s *Server) SetWebhookQueue(q *webhook.Queue) *Server {
	s.webhooks = q
	return s
}

// WithRetention sets the soft-delete retention the admin purge endpoint uses
// when the caller does not override it.
func (s *Server) WithRetention(d time.Duration) *Server {
	s.retentionSeconds = int(d.Seconds())
	return s
}

// dashboardCheck is one health signal: a status, a human-readable detail and the
// measurement behind it.
type dashboardCheck struct {
	Status    string `json:"status"` // ok | degraded | down | unknown
	Detail    string `json:"detail,omitempty"`
	LatencyMs *int64 `json:"latency_ms,omitempty"`
}

// dashboard is the operator health view. It answers the six questions an
// on-call engineer asks first: is the database reachable, is the RPC reachable,
// how far behind is the indexer, when did reconciliation last run, is the
// webhook queue backing up, and how many SSE clients are attached.
type dashboard struct {
	Status         string                   `json:"status"`
	GeneratedAt    time.Time                `json:"generated_at"`
	Database       dashboardCheck           `json:"database"`
	RPC            dashboardCheck           `json:"rpc"`
	Indexer        dashboardIndexer         `json:"indexer"`
	Reconciliation dashboardCheck           `json:"reconciliation"`
	Webhook        dashboardWebhook         `json:"webhook"`
	SSE            dashboardSSE             `json:"sse"`
	SoftDelete     dashboardSoftDeleteCheck `json:"soft_delete"`
	Gaps           *dashboardGapCheck       `json:"gaps,omitempty"`
}

type dashboardIndexer struct {
	Status       string `json:"status"`
	Detail       string `json:"detail,omitempty"`
	CursorLedger int64  `json:"cursor_ledger"`
	ChainTip     int64  `json:"chain_tip"`
	LagLedgers   int64  `json:"lag_ledgers"`
	StaleSeconds *int64 `json:"stale_seconds"`
}

type dashboardWebhook struct {
	Enabled   bool   `json:"enabled"`
	Depth     int    `json:"delivery_queue_depth"`
	Queued    int64  `json:"queued_total"`
	Delivered int64  `json:"delivered_total"`
	Dropped   int64  `json:"dropped_total"`
	Failed    int64  `json:"failed_total"`
	LastError string `json:"last_error,omitempty"`
}

type dashboardSSE struct {
	ActiveConnections int `json:"active_connections"`
}

type dashboardSoftDeleteCheck struct {
	DeletedGrants       int64 `json:"deleted_grants"`
	DeletedInstitutions int64 `json:"deleted_institutions"`
	RetentionSeconds    int   `json:"retention_seconds"`
}

type dashboardGapCheck struct {
	Total         int64 `json:"total"`
	Open          int64 `json:"open"`
	Recovered     int64 `json:"recovered"`
	Partial       int64 `json:"partial"`
	Unrecoverable int64 `json:"unrecoverable"`
}

// healthDashboard serves GET /api/admin/dashboard.
func (s *Server) healthDashboard(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	ctx := r.Context()
	out := dashboard{GeneratedAt: time.Now().UTC(), Status: "ok"}

	// Database: time one cheap round-trip.
	start := time.Now()
	status, err := s.store.IndexerStatus(ctx)
	dbMs := time.Since(start).Milliseconds()
	out.Database.LatencyMs = &dbMs
	if err != nil {
		out.Database = dashboardCheck{Status: "down", Detail: "database unavailable", LatencyMs: &dbMs}
		out.Status = "down"
	} else {
		out.Database.Status = "ok"
	}

	// Indexer lag and staleness.
	out.Indexer = indexerHealth(status, err, s.readyMaxStale)

	// Reconciliation freshness.
	out.Reconciliation = reconcileHealth(status.LastReconcileAt, status.LastReconcileRepairs)
	if out.Reconciliation.Status == "degraded" && out.Status == "ok" {
		out.Status = "degraded"
	}

	// RPC reachability.
	if s.prober != nil {
		start := time.Now()
		_, rpcErr := s.prober.LatestLedger(ctx)
		rpcMs := time.Since(start).Milliseconds()
		out.RPC.LatencyMs = &rpcMs
		if rpcErr != nil {
			out.RPC.Status = "down"
			out.RPC.Detail = "rpc unavailable"
			out.Status = "degraded"
			slog.Default().WarnContext(ctx, "dashboard rpc probe failed", "error", rpcErr)
		} else {
			out.RPC.Status = "ok"
		}
	} else {
		out.RPC.Status = "unknown"
	}

	// Webhook queue depth.
	if s.webhooks != nil && s.webhooks.Enabled() {
		st := s.webhooks.Stats()
		out.Webhook = dashboardWebhook{
			Enabled: true, Depth: st.Depth, Queued: st.Queued,
			Delivered: st.Delivered, Dropped: st.Dropped, Failed: st.Failed,
			LastError: st.LastError,
		}
		if st.Depth > 0 && st.LastError != "" {
			out.Status = "degraded"
		}
	}

	// Active SSE connections.
	if s.broker != nil {
		out.SSE.ActiveConnections = s.broker.Subscribers()
	}

	// Soft-deleted rows waiting for restore or purge, plus the gap summary.
	if grants, insts, err := s.store.CountDeleted(ctx); err == nil {
		out.SoftDelete = dashboardSoftDeleteCheck{
			DeletedGrants: grants, DeletedInstitutions: insts,
			RetentionSeconds: s.retentionSeconds,
		}
	}
	if summary, err := s.store.GapSummary(ctx); err == nil {
		out.Gaps = &dashboardGapCheck{
			Total: summary.Total, Open: summary.Open, Recovered: summary.Recovered,
			Partial: summary.Partial, Unrecoverable: summary.Unrecoverable,
		}
		if summary.Unrecoverable > 0 && out.Status == "ok" {
			out.Status = "degraded"
		}
	}

	writeJSON(w, http.StatusOK, out)
}

// indexerHealth turns the indexer status into a dashboard check plus the raw
// numbers. It is "down" before the first sync, "degraded" when stale or lagging
// by more than a small margin, and "ok" otherwise.
func indexerHealth(st store.IndexerStatus, err error, maxStale time.Duration) dashboardIndexer {
	out := dashboardIndexer{
		CursorLedger: st.CursorLedger,
		ChainTip:     st.ChainTip,
		LagLedgers:   st.LagLedgers,
		StaleSeconds: st.StaleSeconds,
	}
	if err != nil {
		out.Status = "down"
		out.Detail = "database unavailable"
		return out
	}
	if st.UpdatedAt == nil {
		out.Status = "down"
		out.Detail = "indexer has not synced yet"
		return out
	}
	if st.StaleSeconds != nil && *st.StaleSeconds > int64(maxStale.Seconds()) {
		out.Status = "degraded"
		out.Detail = "indexer stale"
		return out
	}
	out.Status = "ok"
	return out
}

func reconcileHealth(at *time.Time, repairs *int) dashboardCheck {
	if at == nil {
		return dashboardCheck{Status: "unknown", Detail: "no reconciliation pass recorded"}
	}
	age := time.Since(*at)
	if age > reconcileMaxFresh {
		return dashboardCheck{Status: "degraded", Detail: "last pass older than " + reconcileMaxFresh.String()}
	}
	detail := "last pass " + at.UTC().Format(time.RFC3339)
	if repairs != nil && *repairs > 0 {
		detail += ", repairs: " + strconv.Itoa(*repairs)
	}
	return dashboardCheck{Status: "ok", Detail: detail}
}

// errNonNegative marks a query parameter that must be a non-negative integer.
var errNonNegative = errors.New("must be a non-negative integer")

func parseNonNegativeInt(raw string) (int, error) {
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, errNonNegative
	}
	return n, nil
}
