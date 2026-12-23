// Package webhook delivers indexed activity to an operator-configured HTTP
// endpoint. It is deliberately small: a bounded in-memory queue plus a single
// background sender, so the indexer never blocks on a slow or failing receiver.
//
// The queue depth is the number of deliveries waiting to be sent, which the
// admin dashboard reports. With no WEBHOOK_URL the queue is disabled and
// Enqueue is a no-op, so the feature costs nothing when unused.
package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Delivery is one queued webhook payload.
type Delivery struct {
	Event     string          `json:"event"`
	Ledger    int64           `json:"ledger"`
	TxHash    string          `json:"tx_hash"`
	Contract  string          `json:"contract"`
	Payload   json.RawMessage `json:"payload"`
	QueuedAt  time.Time       `json:"queued_at"`
	Attempts  int             `json:"attempts"`
	MaxTries  int             `json:"-"`
	NextRetry time.Time       `json:"-"`
}

// Queue buffers deliveries and posts them one at a time.
type Queue struct {
	url    string
	client *http.Client
	ch     chan Delivery

	queued    atomic.Int64
	dropped   atomic.Int64
	delivered atomic.Int64
	failed    atomic.Int64

	mu   sync.RWMutex
	last error
}

// NewQueue builds a queue that posts to url. An empty url returns a disabled
// queue: Depth stays 0 and Enqueue does nothing. capacity is clamped to at
// least 1.
func NewQueue(url string, capacity int) *Queue {
	if capacity < 1 {
		capacity = 1
	}
	return &Queue{
		url:    url,
		client: &http.Client{Timeout: 10 * time.Second},
		ch:     make(chan Delivery, capacity),
	}
}

// Enabled reports whether the queue has a destination.
func (q *Queue) Enabled() bool { return q != nil && q.url != "" }

// Enqueue adds a delivery without blocking. When the queue is full the delivery
// is dropped and counted, because a full queue means the receiver is down and
// holding up the indexer would lose more data than dropping one notification.
func (q *Queue) Enqueue(d Delivery) bool {
	if !q.Enabled() {
		return false
	}
	if d.QueuedAt.IsZero() {
		d.QueuedAt = time.Now().UTC()
	}
	select {
	case q.ch <- d:
		q.queued.Add(1)
		return true
	default:
		q.dropped.Add(1)
		return false
	}
}

// Depth is the number of deliveries waiting to be sent.
func (q *Queue) Depth() int {
	if q == nil {
		return 0
	}
	return len(q.ch)
}

// Stats is a snapshot of queue counters for the dashboard.
type Stats struct {
	Depth     int    `json:"depth"`
	Queued    int64  `json:"queued_total"`
	Delivered int64  `json:"delivered_total"`
	Dropped   int64  `json:"dropped_total"`
	Failed    int64  `json:"failed_total"`
	LastError string `json:"last_error,omitempty"`
}

// Stats returns the current counters.
func (q *Queue) Stats() Stats {
	if q == nil {
		return Stats{}
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	s := Stats{
		Depth:     len(q.ch),
		Queued:    q.queued.Load(),
		Delivered: q.delivered.Load(),
		Dropped:   q.dropped.Load(),
		Failed:    q.failed.Load(),
	}
	if q.last != nil {
		s.LastError = q.last.Error()
	}
	return s
}

// Run consumes the queue until ctx is cancelled. A failed delivery is retried
// twice with a short backoff before it is counted as failed.
func (q *Queue) Run(ctx context.Context) {
	if !q.Enabled() {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-q.ch:
			q.deliver(ctx, d)
		}
	}
}

func (q *Queue) deliver(ctx context.Context, d Delivery) {
	const maxTries = 3
	for attempt := 1; attempt <= maxTries; attempt++ {
		err := q.post(ctx, d)
		if err == nil {
			q.delivered.Add(1)
			q.clearError()
			return
		}
		q.setError(err)
		slog.Default().WarnContext(ctx, "webhook delivery failed",
			"event", d.Event, "ledger", d.Ledger, "attempt", attempt, "error", err)
		if attempt == maxTries {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	q.failed.Add(1)
}

func (q *Queue) post(ctx context.Context, d Delivery) error {
	body, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("marshal delivery: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, q.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "tuitio-backend-webhook/1")
	resp, err := q.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("receiver returned status %d", resp.StatusCode)
	}
	return nil
}

func (q *Queue) setError(err error) {
	q.mu.Lock()
	q.last = err
	q.mu.Unlock()
}

func (q *Queue) clearError() {
	q.mu.Lock()
	q.last = nil
	q.mu.Unlock()
}
