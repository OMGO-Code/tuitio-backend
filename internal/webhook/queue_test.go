package webhook

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// TestDisabledQueueIsNoOp checks a queue with no URL accepts nothing and reports
// zero depth, so the feature costs nothing when unused.
func TestDisabledQueueIsNoOp(t *testing.T) {
	q := NewQueue("", 4)
	if q.Enabled() {
		t.Fatal("queue without a URL must be disabled")
	}
	if q.Enqueue(Delivery{Event: "e"}) {
		t.Error("Enqueue on a disabled queue must report false")
	}
	if q.Depth() != 0 {
		t.Errorf("depth = %d, want 0", q.Depth())
	}
}

// TestQueueDepthAndDelivery runs a real receiver and checks the queued delivery
// arrives, is counted as delivered, and drains the depth.
func TestQueueDepthAndDelivery(t *testing.T) {
	var mu sync.Mutex
	var got []Delivery
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var d Delivery
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
			t.Errorf("decode delivery: %v", err)
		}
		mu.Lock()
		got = append(got, d)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	q := NewQueue(recv.URL, 8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Run(ctx)

	if !q.Enqueue(Delivery{Event: "term_attested", Ledger: 42, Payload: json.RawMessage(`{"grant_id":1}`)}) {
		t.Fatal("Enqueue reported false")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if q.Stats().Delivered == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := q.Stats()
	if st.Delivered != 1 {
		t.Fatalf("delivered = %d, want 1 (stats %+v)", st.Delivered, st)
	}
	if st.Queued != 1 {
		t.Errorf("queued = %d, want 1", st.Queued)
	}
	if st.Depth != 0 {
		t.Errorf("depth = %d, want 0 after delivery", st.Depth)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0].Event != "term_attested" || got[0].Ledger != 42 {
		t.Fatalf("receiver got %+v", got)
	}
	if got[0].QueuedAt.IsZero() {
		t.Error("queued_at must be stamped")
	}
}

// TestQueueDropsWhenFull checks a full queue drops (and counts) the delivery
// instead of blocking the indexer.
func TestQueueDropsWhenFull(t *testing.T) {
	q := NewQueue("http://127.0.0.1:1/never", 1) // no Run: nothing consumes
	if !q.Enqueue(Delivery{Event: "a"}) {
		t.Fatal("first enqueue must succeed")
	}
	if q.Enqueue(Delivery{Event: "b"}) {
		t.Fatal("second enqueue must be dropped on a full queue")
	}
	st := q.Stats()
	if st.Dropped != 1 {
		t.Errorf("dropped = %d, want 1", st.Dropped)
	}
	if st.Depth != 1 {
		t.Errorf("depth = %d, want 1", st.Depth)
	}
}
