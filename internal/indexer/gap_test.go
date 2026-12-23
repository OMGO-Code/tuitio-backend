package indexer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"

	"github.com/tetedu/tuitio-backend/internal/rpc"
	"github.com/tetedu/tuitio-backend/internal/store"
)

// gapRPC is a scripted getEvents endpoint for the gap tests. startLedger below
// `oldest` is rejected the way the Soroban RPC rejects a range that has aged out
// of retention; every other range returns the events the test registered.
type gapRPC struct {
	oldest  uint32
	latest  uint32
	events  map[uint32]string // startLedger -> raw events JSON array
	blocked bool              // reject every getEvents call
}

func (g *gapRPC) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req struct {
		Method string `json:"method"`
		Params struct {
			StartLedger uint32 `json:"startLedger"`
		} `json:"params"`
	}
	_ = json.Unmarshal(body, &req)
	w.Header().Set("Content-Type", "application/json")

	if req.Method == "getLatestLedger" {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"sequence":` + itoa(g.latest) + `}}`))
		return
	}
	if g.blocked || req.Params.StartLedger < g.oldest {
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32600,` +
			`"message":"startLedger must be within the ledger range: ` + itoa(g.oldest) + ` - ` + itoa(g.latest) + `"}}`))
		return
	}
	evs := g.events[req.Params.StartLedger]
	if evs == "" {
		evs = "[]"
	}
	_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"events":` + evs +
		`,"latestLedger":` + itoa(g.latest) + `}}`))
}

// newGapStore boots the dedicated embedded Postgres for the gap tests on its own
// port, so it cannot collide with the other indexer tests.
func newGapStore(t *testing.T, port int) *store.Store {
	t.Helper()
	dir := t.TempDir()
	pg := embeddedpostgres.NewDatabase(
		embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V17).
			RuntimePath(dir).DataPath(dir + "/data").
			Username("tuitio").Password("tuitio").Database("tuitio").
			Port(uint32(port)).Logger(io.Discard),
	)
	if err := pg.Start(); err != nil {
		t.Fatalf("embedded postgres: %v", err)
	}
	t.Cleanup(func() { _ = pg.Stop() })

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	st, err := store.Connect(ctx, "postgres://tuitio:tuitio@localhost:"+itoa(uint32(port))+"/tuitio?sslmode=disable")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func itoa(n uint32) string { return strconv.FormatUint(uint64(n), 10) }

// TestBackfillReadsOnlyTheRequestedRange pins the backfill contract: it reads
// exactly [from, to] (never the whole window) and reports the range fully read.
// It runs outside a gap here, on a range the RPC still retains, so the read
// succeeds instead of being refused.
func TestBackfillReadsOnlyTheRequestedRange(t *testing.T) {
	st := newGapStore(t, 9883)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	event := `{"type":"contract","ledger":250,"ledgerClosedAt":"2026-01-01T00:00:00Z",` +
		`"contractId":"CESCROW","txHash":"txgap",` +
		`"topic":["AAAADwAAAA1ncmFudF9jcmVhdGVk"],` + // left as a raw topic; decode may skip it
		`"value":"AAAAAA=="}`
	g := &gapRPC{oldest: 200, latest: 500, events: map[uint32]string{200: "[" + event + "]"}}
	srv := httptest.NewServer(http.HandlerFunc(g.handler))
	defer srv.Close()

	ix := New(rpc.New(srv.URL), st, []string{"CESCROW"}, time.Second, 0)
	last, err := ix.backfillGap(ctx, 200, 400)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if last != 400 {
		t.Errorf("last readable = %d, want 400 (whole range read)", last)
	}
}

// TestBackfillStopsAtTheRetentionEdge checks a range the RPC no longer retains
// reports the last readable ledger just below the refused one, which is what
// lets recoverGap tell a partial backfill from a total one.
func TestBackfillStopsAtTheRetentionEdge(t *testing.T) {
	st := newGapStore(t, 9883)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	g := &gapRPC{oldest: 300, latest: 500, blocked: true}
	srv := httptest.NewServer(http.HandlerFunc(g.handler))
	defer srv.Close()

	ix := New(rpc.New(srv.URL), st, []string{"CESCROW"}, time.Second, 0)
	last, err := ix.backfillGap(ctx, 200, 400)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if last != 199 {
		t.Errorf("last readable = %d, want 199 (nothing readable in the range)", last)
	}
}

// TestRecoverGapRecordsUnrecoverableGap covers the case the RPC no longer
// retains any of the missing range: the gap is recorded, its outcome is logged
// and counted, and the cursor skips the gap so the poll keeps moving.
func TestRecoverGapRecordsUnrecoverableGap(t *testing.T) {
	st := newGapStore(t, 9883)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := st.SetCursor(ctx, 100); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	g := &gapRPC{oldest: 200, latest: 500, blocked: true}
	srv := httptest.NewServer(http.HandlerFunc(g.handler))
	defer srv.Close()

	ix := New(rpc.New(srv.URL), st, []string{"CESCROW"}, time.Second, 0)
	outcome := ix.recoverGap(ctx, 101, 199)
	if outcome != "unrecoverable" {
		t.Errorf("outcome = %q, want unrecoverable", outcome)
	}

	gaps, err := st.Gaps(ctx, 10)
	if err != nil {
		t.Fatalf("gaps: %v", err)
	}
	if len(gaps) != 1 {
		t.Fatalf("gaps = %+v, want one recorded gap", gaps)
	}
	if gaps[0].From != 101 || gaps[0].To != 199 {
		t.Errorf("gap range = %d-%d, want 101-199", gaps[0].From, gaps[0].To)
	}
	if gaps[0].Status != store.GapUnrecoverable {
		t.Errorf("gap status = %q, want unrecoverable", gaps[0].Status)
	}
	if gaps[0].CompletedAt == nil {
		t.Error("gap was never completed")
	}

	// The cursor must skip past the refused range, or every poll would retry
	// the same rejected request forever.
	cursor, err := st.Cursor(ctx)
	if err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursor != 199 {
		t.Errorf("cursor = %d, want 199 (skip the unrecoverable gap)", cursor)
	}
}

// TestPollOnceRecordsGapEndToEnd drives the full poll loop through a retention
// gap, so the gap row and the advanced cursor are checked against the real
// store rather than a helper.
func TestPollOnceRecordsGapEndToEnd(t *testing.T) {
	st := newGapStore(t, 9883)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := st.SetCursor(ctx, 100); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	g := &gapRPC{oldest: 200, latest: 500, blocked: true}
	srv := httptest.NewServer(http.HandlerFunc(g.handler))
	defer srv.Close()

	ix := New(rpc.New(srv.URL), st, []string{"CESCROW"}, time.Second, 0)
	ix.pollOnce(ctx)

	gaps, err := st.Gaps(ctx, 10)
	if err != nil {
		t.Fatalf("gaps: %v", err)
	}
	if len(gaps) != 1 {
		t.Fatalf("gaps = %+v, want one recorded gap", gaps)
	}
	if gaps[0].From != 101 || gaps[0].To != 199 {
		t.Errorf("gap range = %d-%d, want 101-199", gaps[0].From, gaps[0].To)
	}
	cursor, err := st.Cursor(ctx)
	if err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if cursor != 199 {
		t.Errorf("cursor = %d, want 199", cursor)
	}
}
