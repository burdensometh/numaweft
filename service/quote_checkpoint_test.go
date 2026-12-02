package service_test

import (
	"path/filepath"
	"testing"
	"time"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

// TestReopenPreservesQuoteDeadlineAndFulfillment verifies the requirement that
// after a reopen the original deadlines and committed results are still in
// force: an open quote keeps holding capacity under its stored deadline, a
// fulfilled quote stays fulfilled, and an expired quote cannot be honored.
func TestReopenPreservesQuoteDeadlineAndFulfillment(t *testing.T) {
	svc := testkit.Service()
	start := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	svc.Ledger().SetClock(start)
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	// Open quote with a 60s deadline.
	open, err := svc.Quote(placement.QuoteRequest{QuoteID: "open", ProcessID: "p", Kind: topology.Base, Bytes: 8 << 10, TTLSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	// Fulfilled quote: committed pages that must survive the reopen.
	if _, err := svc.Quote(placement.QuoteRequest{QuoteID: "done", ProcessID: "p", Kind: topology.Base, Bytes: 4096, TTLSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.FulfillQuote(placement.FulfillRequest{QuoteID: "done", ProcessID: "p", MappingID: "m-done"}); err != nil {
		t.Fatal(err)
	}
	// Quote that will expire before the checkpoint.
	if _, err := svc.Quote(placement.QuoteRequest{QuoteID: "stale", ProcessID: "p", Kind: topology.Base, Bytes: 4096, TTLSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	svc.AdvanceClock(11) // stale expires; open remains valid (deadline at +60s)

	path := filepath.Join(t.TempDir(), "state.json")
	if err := svc.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}

	// The fulfilled quote and its pages survive.
	done, ok := reopened.Ledger().Quote("done")
	if !ok || done.State != ledger.QuoteFulfilled {
		t.Fatalf("done quote=%+v ok=%v", done, ok)
	}
	if pages := reopened.Ledger().PagesForProcess("p"); len(pages) != 1 || pages[0].Node != 0 {
		t.Fatalf("committed pages lost: %+v", pages)
	}

	// The open quote keeps its original absolute deadline and still holds capacity.
	rq, ok := reopened.Ledger().Quote("open")
	if !ok {
		t.Fatal("open quote missing after reopen")
	}
	if !rq.ExpiresAt.Equal(open.ExpiresAt) {
		t.Fatalf("deadline changed: before=%s after=%s", open.ExpiresAt, rq.ExpiresAt)
	}
	if rq.State != ledger.QuoteOffered {
		t.Fatalf("open quote state=%s", rq.State)
	}
	if u := reopened.Ledger().Usage(0, topology.Base); u.Reserved != 8<<10 || u.Used != 4096 {
		t.Fatalf("usage after reopen=%+v", u)
	}

	// Advance the reopened clock past the original deadline; the stored
	// deadline still governs expiry rather than a fresh 60s window.
	reopened.Ledger().SetClock(start.Add(61 * time.Second))
	rq, _ = reopened.Ledger().Quote("open")
	if rq.State != ledger.QuoteExpired {
		t.Fatalf("expected expiry against original deadline, state=%s", rq.State)
	}
	if u := reopened.Ledger().Usage(0, topology.Base); u.Reserved != 0 {
		t.Fatalf("reserved after original deadline=%d", u.Reserved)
	}

	// The expired quote remains terminal and cannot be fulfilled after reopen.
	stale, ok := reopened.Ledger().Quote("stale")
	if !ok || stale.State != ledger.QuoteExpired {
		t.Fatalf("stale quote=%+v ok=%v", stale, ok)
	}
	if _, err := reopened.FulfillQuote(placement.FulfillRequest{QuoteID: "stale", ProcessID: "p", MappingID: "late"}); err == nil {
		t.Fatal("expected expired quote fulfillment rejection after reopen")
	}
}
