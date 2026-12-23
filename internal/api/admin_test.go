package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// adminCall issues a request against the full API chain and returns the
// recorder, so tests exercise routing, timeouts and handlers together.
func adminCall(t *testing.T, srv *Server, method, path string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec
}

// TestAdminGrantSoftDeleteRestorePurge walks the whole soft-delete lifecycle:
// a delete hides the grant from normal reads, lists it for the admin view, a
// second delete conflicts, a restore brings it back, and a purge removes it for
// good.
func TestAdminGrantSoftDeleteRestorePurge(t *testing.T) {
	srv := newTestServer(t)

	// The seeded grant is visible before deletion.
	if rec := adminCall(t, srv, http.MethodGet, "/api/grants/0", nil); rec.Code != http.StatusOK {
		t.Fatalf("pre-delete status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Soft delete.
	rec := adminCall(t, srv, http.MethodDelete, "/api/admin/grants/0", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var deleted struct {
		GrantID   int64     `json:"grant_id"`
		DeletedAt time.Time `json:"deleted_at"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &deleted); err != nil {
		t.Fatalf("decode delete: %v", err)
	}
	if deleted.GrantID != 0 || deleted.DeletedAt.IsZero() {
		t.Errorf("delete body = %+v", deleted)
	}

	// Normal reads no longer see it.
	if rec := adminCall(t, srv, http.MethodGet, "/api/grants/0", nil); rec.Code != http.StatusNotFound {
		t.Errorf("get deleted grant status = %d, want 404", rec.Code)
	}
	var list struct {
		Items []struct {
			GrantID int64 `json:"grant_id"`
		} `json:"items"`
	}
	rec = adminCall(t, srv, http.MethodGet, "/api/grants", nil)
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode grants: %v", err)
	}
	for _, g := range list.Items {
		if g.GrantID == 0 {
			t.Error("deleted grant still appears in the normal grant list")
		}
	}

	// The admin view lists it.
	rec = adminCall(t, srv, http.MethodGet, "/api/admin/grants/deleted", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("deleted list status = %d", rec.Code)
	}
	var del struct {
		Items []struct {
			GrantID   int64      `json:"grant_id"`
			DeletedAt *time.Time `json:"deleted_at"`
		} `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &del); err != nil {
		t.Fatalf("decode deleted: %v", err)
	}
	if len(del.Items) != 1 || del.Items[0].GrantID != 0 || del.Items[0].DeletedAt == nil {
		t.Fatalf("deleted grants = %+v, want one row for grant 0", del.Items)
	}

	// A second delete is a conflict, not a silent success.
	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/grants/0", nil); rec.Code != http.StatusConflict {
		t.Errorf("double delete status = %d, want 409", rec.Code)
	}

	// Restore.
	if rec := adminCall(t, srv, http.MethodPost, "/api/admin/grants/0/restore", nil); rec.Code != http.StatusOK {
		t.Fatalf("restore status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec := adminCall(t, srv, http.MethodGet, "/api/grants/0", nil); rec.Code != http.StatusOK {
		t.Errorf("get restored grant status = %d, want 200", rec.Code)
	}
	if rec := adminCall(t, srv, http.MethodPost, "/api/admin/grants/0/restore", nil); rec.Code != http.StatusConflict {
		t.Errorf("restore of a live grant status = %d, want 409", rec.Code)
	}

	// Unknown ids 404 rather than 500.
	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/grants/999", nil); rec.Code != http.StatusNotFound {
		t.Errorf("delete unknown grant status = %d, want 404", rec.Code)
	}

	// Delete again, then purge with a zero retention so the row is eligible now.
	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/grants/0", nil); rec.Code != http.StatusOK {
		t.Fatalf("second delete status = %d", rec.Code)
	}
	rec = adminCall(t, srv, http.MethodPost, "/api/admin/purge?retention_seconds=0", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("purge status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var purged struct {
		Result struct {
			GrantsPurged int64 `json:"grants_purged"`
			TermsPurged  int64 `json:"terms_purged"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &purged); err != nil {
		t.Fatalf("decode purge: %v", err)
	}
	if purged.Result.GrantsPurged != 1 {
		t.Errorf("grants_purged = %d, want 1", purged.Result.GrantsPurged)
	}
	if purged.Result.TermsPurged != 1 {
		t.Errorf("terms_purged = %d, want the purged grant's term", purged.Result.TermsPurged)
	}

	// Purged means gone: not in the deleted list, and restore 404s.
	rec = adminCall(t, srv, http.MethodGet, "/api/admin/grants/deleted", nil)
	if err := json.Unmarshal(rec.Body.Bytes(), &del); err != nil {
		t.Fatalf("decode deleted after purge: %v", err)
	}
	if len(del.Items) != 0 {
		t.Errorf("purged grant still listed: %+v", del.Items)
	}
	if rec := adminCall(t, srv, http.MethodPost, "/api/admin/grants/0/restore", nil); rec.Code != http.StatusNotFound {
		t.Errorf("restore of purged grant status = %d, want 404", rec.Code)
	}
}

// TestAdminInstitutionSoftDeleteRestore covers the same lifecycle for an
// institution, whose key is an address rather than a numeric id.
func TestAdminInstitutionSoftDeleteRestore(t *testing.T) {
	srv := newTestServer(t)

	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/institutions/GSCHOOL", nil); rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec := adminCall(t, srv, http.MethodGet, "/api/institutions/GSCHOOL", nil); rec.Code != http.StatusNotFound {
		t.Errorf("get deleted institution status = %d, want 404", rec.Code)
	}
	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/institutions/GSCHOOL", nil); rec.Code != http.StatusConflict {
		t.Errorf("double delete status = %d, want 409", rec.Code)
	}

	rec := adminCall(t, srv, http.MethodGet, "/api/admin/institutions/deleted", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("deleted list status = %d", rec.Code)
	}
	var del struct {
		Items []struct {
			Address string `json:"address"`
		} `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &del); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(del.Items) != 1 || del.Items[0].Address != "GSCHOOL" {
		t.Fatalf("deleted institutions = %+v", del.Items)
	}

	if rec := adminCall(t, srv, http.MethodPost, "/api/admin/institutions/GSCHOOL/restore", nil); rec.Code != http.StatusOK {
		t.Fatalf("restore status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec := adminCall(t, srv, http.MethodGet, "/api/institutions/GSCHOOL", nil); rec.Code != http.StatusOK {
		t.Errorf("get restored institution status = %d, want 200", rec.Code)
	}
}

// TestAdminTokenGuard checks ADMIN_TOKEN is enforced as a bearer token, and that
// an unset token leaves the routes open.
func TestAdminTokenGuard(t *testing.T) {
	srv := newTestServer(t).WithAdminToken("s3cret")

	if rec := adminCall(t, srv, http.MethodGet, "/api/admin/grants/deleted", nil); rec.Code != http.StatusUnauthorized {
		t.Errorf("no token status = %d, want 401", rec.Code)
	}
	if rec := adminCall(t, srv, http.MethodDelete, "/api/admin/grants/0", map[string]string{"Authorization": "Bearer wrong"}); rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong token status = %d, want 401", rec.Code)
	}
	if rec := adminCall(t, srv, http.MethodGet, "/api/admin/grants/deleted", map[string]string{"Authorization": "Bearer s3cret"}); rec.Code != http.StatusOK {
		t.Errorf("valid token status = %d, want 200", rec.Code)
	}

	// With no token configured the routes are open (development mode).
	srv.WithAdminToken("")
	if rec := adminCall(t, srv, http.MethodGet, "/api/admin/grants/deleted", nil); rec.Code != http.StatusOK {
		t.Errorf("unset token status = %d, want 200", rec.Code)
	}
}

// TestAdminDashboardReportsHealth checks the dashboard aggregates every health
// signal and reports the webhook queue depth and SSE count it was given.
func TestAdminDashboardReportsHealth(t *testing.T) {
	srv := newTestServer(t)
	ctx := context.Background()
	if err := srv.store.RecordProgress(ctx, 200, 260); err != nil {
		t.Fatalf("record progress: %v", err)
	}
	if err := srv.store.RecordReconcile(ctx, 2); err != nil {
		t.Fatalf("record reconcile: %v", err)
	}
	if _, err := srv.store.RecordGap(ctx, 150, 180); err != nil {
		t.Fatalf("record gap: %v", err)
	}

	rec := adminCall(t, srv, http.MethodGet, "/api/admin/dashboard", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Status   string                  `json:"status"`
		Database struct{ Status string } `json:"database"`
		RPC      struct{ Status string } `json:"rpc"`
		Indexer  struct {
			LagLedgers   int64 `json:"lag_ledgers"`
			CursorLedger int64 `json:"cursor_ledger"`
		} `json:"indexer"`
		Reconciliation struct{ Status string } `json:"reconciliation"`
		Webhook        struct {
			Enabled bool `json:"enabled"`
			Depth   int  `json:"delivery_queue_depth"`
		} `json:"webhook"`
		SSE struct {
			ActiveConnections int `json:"active_connections"`
		} `json:"sse"`
		Gaps struct {
			Total int64 `json:"total"`
			Open  int64 `json:"open"`
		} `json:"gaps"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Database.Status != "ok" {
		t.Errorf("database status = %q, want ok", body.Database.Status)
	}
	if body.RPC.Status != "unknown" {
		t.Errorf("rpc status = %q, want unknown without a prober", body.RPC.Status)
	}
	if body.Indexer.CursorLedger != 200 || body.Indexer.LagLedgers != 60 {
		t.Errorf("indexer = %+v, want cursor 200 lag 60", body.Indexer)
	}
	if body.Reconciliation.Status != "ok" {
		t.Errorf("reconciliation status = %q, want ok", body.Reconciliation.Status)
	}
	if body.Webhook.Enabled {
		t.Error("webhook reported enabled without a queue")
	}
	if body.SSE.ActiveConnections != 0 {
		t.Errorf("sse connections = %d, want 0", body.SSE.ActiveConnections)
	}
	if body.Gaps.Total != 1 || body.Gaps.Open != 1 {
		t.Errorf("gaps = %+v, want one open gap", body.Gaps)
	}
}
