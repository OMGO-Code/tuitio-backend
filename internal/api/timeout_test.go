package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestTimeoutCategoryClassification pins the mapping from a path to its budget
// category, so a new route cannot silently land in the wrong bucket.
func TestTimeoutCategoryClassification(t *testing.T) {
	srv := New(nil).WithTimeouts(2*time.Second, 5*time.Second, 30*time.Second)
	cases := []struct {
		path     string
		category string
		budget   time.Duration
	}{
		{"/healthz", CategoryShort, 2 * time.Second},
		{"/readyz", CategoryShort, 2 * time.Second},
		{"/", CategoryShort, 2 * time.Second},
		{"/openapi.json", CategoryShort, 2 * time.Second},
		{"/api/grants/7", CategoryShort, 2 * time.Second},
		{"/api/institutions/GABC", CategoryShort, 2 * time.Second},
		{"/api/grants", CategoryMedium, 5 * time.Second},
		{"/api/institutions", CategoryMedium, 5 * time.Second},
		{"/api/activity", CategoryMedium, 5 * time.Second},
		{"/api/grants/due", CategoryMedium, 5 * time.Second},
		{"/api/stats", CategoryLong, 30 * time.Second},
		{"/api/indexer", CategoryLong, 30 * time.Second},
		{"/api/admin/dashboard", CategoryLong, 30 * time.Second},
		{"/api/admin/purge", CategoryLong, 30 * time.Second},
		{"/api/activity/stream", CategoryStream, 0},
	}
	for _, c := range cases {
		budget, category := srv.timeoutFor(c.path)
		if category != c.category || budget != c.budget {
			t.Errorf("%s: got (%s, %v), want (%s, %v)", c.path, category, budget, c.category, c.budget)
		}
	}
}

// TestTimeoutReturns504 checks a handler that overruns its budget is answered
// with one clean 504 JSON body naming the category and the budget, and that the
// slow handler's own (late) write never reaches the client.
func TestTimeoutReturns504(t *testing.T) {
	srv := New(nil).WithTimeouts(20*time.Millisecond, time.Second, time.Second)

	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		writeJSON(w, http.StatusOK, map[string]string{"late": "body"})
	})
	h := srv.timeoutMiddleware(slow)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body["error"] != "request timed out" {
		t.Errorf("error = %v", body["error"])
	}
	if body["category"] != CategoryShort {
		t.Errorf("category = %v, want short", body["category"])
	}
	if body["timeout_ms"] != float64(20) {
		t.Errorf("timeout_ms = %v, want 20", body["timeout_ms"])
	}
}

// TestTimeoutPassesFastResponseThrough checks a handler inside its budget is
// buffered and then delivered unchanged, headers included.
func TestTimeoutPassesFastResponseThrough(t *testing.T) {
	srv := New(nil).WithTimeouts(time.Second, time.Second, time.Second)

	fast := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Test", "yes")
		writeJSON(w, http.StatusTeapot, map[string]string{"ok": "1"})
	})
	h := srv.timeoutMiddleware(fast)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/grants", nil))

	if rec.Code != http.StatusTeapot {
		t.Fatalf("status = %d, want 418", rec.Code)
	}
	if rec.Header().Get("X-Test") != "yes" {
		t.Errorf("handler header was lost")
	}
	if rec.Body.String() != "{\"ok\":\"1\"}\n" {
		t.Errorf("body = %q", rec.Body.String())
	}
}

// TestTimeoutExemptsStream checks the SSE route is never wrapped in a deadline:
// the stream is supposed to stay open past every request budget.
func TestTimeoutExemptsStream(t *testing.T) {
	srv := New(nil).WithTimeouts(10*time.Millisecond, 10*time.Millisecond, 10*time.Millisecond)

	var sawDeadline bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, sawDeadline = r.Context().Deadline()
		w.WriteHeader(http.StatusOK)
	})
	rec := httptest.NewRecorder()
	srv.timeoutMiddleware(h).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/activity/stream", nil))

	if sawDeadline {
		t.Error("stream handler received a context deadline")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}
