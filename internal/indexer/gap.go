package indexer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/tetedu/tuitio-backend/internal/metrics"
	"github.com/tetedu/tuitio-backend/internal/rpc"
	"github.com/tetedu/tuitio-backend/internal/store"
)

// backfillGap reads only the missing ledger range [from, to] and applies any
// events it finds, instead of throwing the whole range away. It returns the
// highest ledger it could read: to when the range was fully read, or the ledger
// just before the point where the RPC stopped retaining history.
//
// A range error inside the backfill is not a failure: it means the RPC's
// retention window has moved past that part of the gap, which is exactly what
// reconciliation exists to repair. Any other error aborts the backfill so the
// next poll retries it.
func (ix *Indexer) backfillGap(ctx context.Context, from, to int64) (int64, error) {
	if from > to {
		return from - 1, nil
	}
	cursor := from
	for cursor <= to {
		events, latest, err := ix.rpc.Events(ctx, uint32(cursor), ix.contracts)
		if err != nil {
			var re *rpc.RangeError
			if errors.As(err, &re) {
				return cursor - 1, nil
			}
			return cursor - 1, err
		}
		if len(events) == 0 {
			// getEvents returned no matching event for everything it scanned,
			// so the range up to the tip it reported is clean.
			if int64(latest) >= to {
				return to, nil
			}
			cursor = int64(latest) + 1
			continue
		}

		var applied []store.Applied
		maxLedger := int64(0)
		for _, ev := range events {
			if int64(ev.Ledger) > maxLedger {
				maxLedger = int64(ev.Ledger)
			}
			decoded, err := decodeEvent(ev)
			if err != nil {
				slog.Default().WarnContext(ctx, "indexer backfill skipping undecodable event", "ledger", ev.Ledger, "error", err)
				continue
			}
			if decoded == nil {
				continue
			}
			applied = append(applied, store.Applied{
				Event: eventName(ev), Ledger: int64(ev.Ledger),
				TxHash: ev.TxHash, Contract: ev.ContractID, Decoded: decoded,
			})
		}

		if err := ix.store.Apply(ctx, applied, maxLedger); err != nil {
			return maxLedger - 1, fmt.Errorf("apply backfilled events up to ledger %d: %w", maxLedger, err)
		}
		ix.recordActivity(ctx, events)

		slog.Default().InfoContext(ctx, "indexer backfilled gap range",
			"from", from, "to", to, "ledger", maxLedger, "events", len(events), "applied", len(applied))

		if maxLedger >= to {
			return to, nil
		}
		cursor = maxLedger + 1
	}
	return to, nil
}

// recoverGap is the full gap flow: record the gap, run the targeted backfill,
// log and count the outcome, and move the cursor to the last ledger that is now
// accounted for. It returns how the gap was resolved.
func (ix *Indexer) recoverGap(ctx context.Context, from, to int64) (outcome string) {
	gapID, err := ix.store.RecordGap(ctx, from, to)
	if err != nil {
		slog.Default().ErrorContext(ctx, "indexer record gap", "from", from, "to", to, "error", err)
	}

	slog.Default().WarnContext(ctx, "indexer ledger gap detected",
		"from", from, "to", to, "ledgers", to-from+1, "gap_id", gapID)

	lastReadable, err := ix.backfillGap(ctx, from, to)
	if err != nil {
		slog.Default().ErrorContext(ctx, "indexer gap backfill failed; will retry on the next poll",
			"from", from, "to", to, "error", err)
		metrics.RecordGap(from, to, metrics.GapUnrecoverable)
		return metrics.GapUnrecoverable
	}

	outcome = metrics.GapRecovered
	status := store.GapRecovered
	note := ""
	switch {
	case lastReadable >= to:
		// Whole range read: the read model has no hole.
	case lastReadable >= from:
		outcome = metrics.GapPartial
		status = store.GapPartial
		note = fmt.Sprintf("recovered ledgers %d-%d; %d-%d aged out of the RPC retention window",
			from, lastReadable, lastReadable+1, to)
	default:
		outcome = metrics.GapUnrecoverable
		status = store.GapUnrecoverable
		note = "range aged out of the RPC retention window; reconciliation must rebuild it"
	}

	slog.Default().WarnContext(ctx, "indexer gap resolved",
		"from", from, "to", to, "outcome", outcome, "readable_to", lastReadable)
	metrics.RecordGap(from, to, outcome)
	if gapID != 0 {
		if err := ix.store.CompleteGap(ctx, gapID, status, note); err != nil {
			slog.Default().ErrorContext(ctx, "indexer complete gap", "gap_id", gapID, "error", err)
		}
	}

	// Move the cursor to the last ledger now accounted for. When the gap was
	// only partly recovered this still skips forward over the unreadable tail,
	// so the poll cannot get stuck on the same rejected range. When nothing in
	// the range was readable, skip the whole gap: reconciliation rebuilds it,
	// and retrying a range the RPC has already refused would wedge the poll.
	next := lastReadable
	if lastReadable < from {
		next = to
	}
	if err := ix.store.SetCursor(ctx, next); err != nil {
		slog.Default().ErrorContext(ctx, "indexer set cursor", "cursor", lastReadable, "error", err)
	}
	return outcome
}
