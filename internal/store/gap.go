package store

import (
	"context"
	"time"
)

// Gap statuses recorded in indexer_gaps.
const (
	// GapDetected means the range was found missing and the backfill has not
	// finished yet (the process may even have crashed mid-recovery).
	GapDetected = "detected"
	// GapRecovered means the targeted backfill read the whole missing range.
	GapRecovered = "recovered"
	// GapPartial means the backfill recovered part of the range and the rest
	// aged out of the RPC's retention window.
	GapPartial = "partial"
	// GapUnrecoverable means the RPC no longer retains any of the range, so the
	// read model relies on reconciliation to repair it.
	GapUnrecoverable = "unrecoverable"
)

// Gap is one recorded ledger-range gap in the indexer's history.
type Gap struct {
	ID          int64      `json:"id"`
	From        int64      `json:"from"`
	To          int64      `json:"to"`
	Ledgers     int64      `json:"ledgers"`
	Status      string     `json:"status"`
	DetectedAt  time.Time  `json:"detected_at"`
	CompletedAt *time.Time `json:"completed_at"`
	Note        string     `json:"note,omitempty"`
}

// RecordGap notes that history was skipped because it aged out of the RPC's
// retention window, and opens a row in indexer_gaps for the targeted backfill to
// close. The indexer_state columns keep the last-gap summary that GET
// /api/indexer reports. It returns the new gap's id.
func (s *Store) RecordGap(ctx context.Context, from, to int64) (int64, error) {
	if _, err := s.pool.Exec(ctx, `
		UPDATE indexer_state
		SET last_gap_from = $1, last_gap_to = $2, last_gap_at = now()
		WHERE id = 1`, from, to); err != nil {
		return 0, err
	}
	var id int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO indexer_gaps (gap_from, gap_to, status)
		VALUES ($1, $2, $3)
		RETURNING id`, from, to, GapDetected).Scan(&id)
	return id, err
}

// CompleteGap records the outcome of a gap's targeted backfill.
func (s *Store) CompleteGap(ctx context.Context, id int64, status, note string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE indexer_gaps
		SET status = $1, note = NULLIF($2, ''), completed_at = now()
		WHERE id = $3`, status, note, id)
	return err
}

// Gaps returns the most recent detected gaps, newest first.
func (s *Store) Gaps(ctx context.Context, limit int) ([]Gap, error) {
	if limit < 1 || limit > MaxPageLimit {
		limit = DefaultPageLimit
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, gap_from, gap_to, status, detected_at, completed_at, COALESCE(note, '')
		FROM indexer_gaps
		ORDER BY detected_at DESC, id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Gap, 0)
	for rows.Next() {
		var g Gap
		if err := rows.Scan(&g.ID, &g.From, &g.To, &g.Status, &g.DetectedAt, &g.CompletedAt, &g.Note); err != nil {
			return nil, err
		}
		g.Ledgers = g.To - g.From + 1
		if g.Ledgers < 0 {
			g.Ledgers = 0
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// GapSummary is the small gap aggregate the admin dashboard shows.
type GapSummary struct {
	Total         int64 `json:"total"`
	Open          int64 `json:"open"`
	Recovered     int64 `json:"recovered"`
	Partial       int64 `json:"partial"`
	Unrecoverable int64 `json:"unrecoverable"`
}

// GapSummary counts detected gaps by status. "Open" counts gaps whose backfill
// never completed, which includes one interrupted by a crash.
func (s *Store) GapSummary(ctx context.Context) (GapSummary, error) {
	var g GapSummary
	err := s.pool.QueryRow(ctx, `
		SELECT
		  COUNT(*),
		  COUNT(*) FILTER (WHERE status = 'detected'),
		  COUNT(*) FILTER (WHERE status = 'recovered'),
		  COUNT(*) FILTER (WHERE status = 'partial'),
		  COUNT(*) FILTER (WHERE status = 'unrecoverable')
		FROM indexer_gaps`).Scan(&g.Total, &g.Open, &g.Recovered, &g.Partial, &g.Unrecoverable)
	return g, err
}
