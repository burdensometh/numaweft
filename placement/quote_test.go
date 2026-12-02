package placement_test

import (
	"testing"
	"time"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

// newPinnedClockService wires a deterministic ledger clock so quote expiry is
// testable without sleeping.
func newPinnedClockService(t *testing.T) *testServiceClock {
	t.Helper()
	svc := testkit.Service()
	start := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	svc.Ledger().SetClock(start)
	return &testServiceClock{Service: svc, start: start}
}

type testServiceClock struct {
	*service.Service
	start time.Time
}

func TestQuoteHoldsCapacityUntilFulfilled(t *testing.T) {
	env := newPinnedClockService(t)
	s := env.Service
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	// Quote half of node 0 base capacity.
	q, err := s.Quote(placement.QuoteRequest{QuoteID: "q1", ProcessID: "p", Kind: topology.Base, Bytes: 32 << 10, TTLSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	if q.State != ledger.QuoteOffered || q.Node != 0 {
		t.Fatalf("quote=%+v", q)
	}
	u := s.Ledger().Usage(0, topology.Base)
	if u.Used != 0 || u.Reserved != 32<<10 {
		t.Fatalf("usage=%+v", u)
	}
	// A competing allocation that needs more than the genuine free space must
	// be rejected even though no real pages exist yet: the quote holds capacity.
	// Pin the request to node 0 so it cannot spill onto the empty node 1.
	if _, err := s.Allocate(placement.Request{RequestID: "a1", ProcessID: "p", MappingID: "m1", Kind: topology.Base, Bytes: 40 << 10, PreferredNodes: []int{0}}); err == nil {
		t.Fatal("expected capacity rejection while quote is open")
	}
	// Fulfilling converts the held capacity into real pages exactly once.
	fr, err := s.FulfillQuote(placement.FulfillRequest{QuoteID: "q1", ProcessID: "p", MappingID: "heap"})
	if err != nil {
		t.Fatal(err)
	}
	if fr.State != ledger.QuoteFulfilled || len(fr.Pages) != 8 {
		t.Fatalf("fulfill=%+v pages=%d", fr, len(fr.Pages))
	}
	u = s.Ledger().Usage(0, topology.Base)
	if u.Used != 32<<10 || u.Reserved != 0 {
		t.Fatalf("usage after fulfill=%+v", u)
	}
	// A second fulfillment of the same quote must not create a second set of
	// pages. At the engine layer the repeated call replays the stored receipt
	// (idempotent), so the page count stays exactly the committed set.
	if _, err := s.FulfillQuote(placement.FulfillRequest{QuoteID: "q1", ProcessID: "p", MappingID: "heap2"}); err != nil {
		t.Fatalf("duplicate fulfill should replay, got %v", err)
	}
	if len(s.Ledger().AllPages()) != 8 {
		t.Fatalf("pages after duplicate fulfill=%d", len(s.Ledger().AllPages()))
	}
	// The ledger itself enforces single fulfillment: directly attempting a
	// second commit against the now-fulfilled quote is rejected.
	if _, err := s.Ledger().FulfillQuote("q1", []ledger.Page{{ID: ledger.PageID{ProcessID: "p", MappingID: "heap2", Index: 0, Generation: 1}, Node: 0, Kind: topology.Base, Bytes: 32 << 10}}); err == nil {
		t.Fatal("expected ledger double-fulfill rejection")
	}
	// Replaying the original fulfillment request returns the stored receipt, no new pages.
	replay, err := s.FulfillQuote(placement.FulfillRequest{QuoteID: "q1", ProcessID: "p", MappingID: "heap"})
	if err != nil || !replay.Replayed || len(replay.Pages) != 8 {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
}

func TestQuoteExpiryFreesCapacityButBlocksFulfillment(t *testing.T) {
	env := newPinnedClockService(t)
	s := env.Service
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "qexp", ProcessID: "p", Kind: topology.Base, Bytes: 32 << 10, TTLSeconds: 30}); err != nil {
		t.Fatal(err)
	}
	// Before the deadline, capacity is held.
	if u := s.Ledger().Usage(0, topology.Base); u.Reserved != 32<<10 {
		t.Fatalf("reserved=%d", u.Reserved)
	}
	// Advance past the deadline. The quote becomes expired and frees capacity.
	s.AdvanceClock(31)
	got, ok := s.Ledger().Quote("qexp")
	if !ok || got.State != ledger.QuoteExpired {
		t.Fatalf("quote state=%+v ok=%v", got, ok)
	}
	if u := s.Ledger().Usage(0, topology.Base); u.Reserved != 0 {
		t.Fatalf("reserved after expiry=%d", u.Reserved)
	}
	// Capacity is reusable: another allocation can now take the space.
	if _, err := s.Allocate(placement.Request{RequestID: "a2", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 48 << 10}); err != nil {
		t.Fatalf("reuse capacity: %v", err)
	}
	// The old quote cannot be fulfilled after expiry.
	if _, err := s.FulfillQuote(placement.FulfillRequest{QuoteID: "qexp", ProcessID: "p", MappingID: "late"}); err == nil {
		t.Fatal("expected expired quote fulfillment rejection")
	}
	// The old quote id cannot be re-created: identity is permanent.
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "qexp", ProcessID: "p", Kind: topology.Base, Bytes: 4096}); err == nil {
		t.Fatal("expected quote id reuse rejection")
	}
	// The expired record is retained for the audit trail.
	if len(s.Ledger().AllQuotes()) != 2 {
		t.Fatalf("quotes=%d", len(s.Ledger().AllQuotes()))
	}
}

func TestQuoteReleaseFreesCapacityAndBlocksFulfillment(t *testing.T) {
	env := newPinnedClockService(t)
	s := env.Service
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "qr", ProcessID: "p", Kind: topology.Huge, Bytes: 2 << 20, TTLSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	if u := s.Ledger().Usage(0, topology.Huge); u.Reserved != 2<<20 {
		t.Fatalf("reserved=%d", u.Reserved)
	}
	rel, err := s.ReleaseQuote("qr")
	if err != nil || rel.State != ledger.QuoteReleased {
		t.Fatalf("release=%+v err=%v", rel, err)
	}
	if u := s.Ledger().Usage(0, topology.Huge); u.Reserved != 0 {
		t.Fatalf("reserved after release=%d", u.Reserved)
	}
	if _, err := s.FulfillQuote(placement.FulfillRequest{QuoteID: "qr", ProcessID: "p", MappingID: "m"}); err == nil {
		t.Fatal("expected released quote fulfillment rejection")
	}
	// Releasing again is a safe no-op that returns the terminal quote.
	again, err := s.ReleaseQuote("qr")
	if err != nil || again.State != ledger.QuoteReleased {
		t.Fatalf("re-release=%+v err=%v", again, err)
	}
}

func TestQuoteIsIdempotentAndHugePageAware(t *testing.T) {
	env := newPinnedClockService(t)
	s := env.Service
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	req := placement.QuoteRequest{QuoteID: "same", ProcessID: "p", Kind: topology.Base, Bytes: 8192, TTLSeconds: 60}
	a, err := s.Quote(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Quote(req)
	if err != nil || !b.Replayed || a.Node != b.Node || a.ExpiresAt != b.ExpiresAt {
		t.Fatalf("quote not idempotent: a=%+v b=%+v err=%v", a, b, err)
	}
	// Huge-page quotes use the huge page size and capacity independently.
	hq, err := s.Quote(placement.QuoteRequest{QuoteID: "huge", ProcessID: "p", Kind: topology.Huge, Bytes: 2 << 20, TTLSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	if hq.PageSize != 2<<20 {
		t.Fatalf("huge page size=%d", hq.PageSize)
	}
	// Unaligned huge bytes are rejected.
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "bad", ProcessID: "p", Kind: topology.Huge, Bytes: (2 << 20) + 4096, TTLSeconds: 60}); err == nil {
		t.Fatal("expected alignment error")
	}
}

func TestAuditDistinguishesUsedReservedAndFree(t *testing.T) {
	env := newPinnedClockService(t)
	s := env.Service
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	// One fulfilled allocation (used) and one open quote (reserved).
	if _, err := s.Allocate(placement.Request{RequestID: "done", ProcessID: "p", MappingID: "m-used", Kind: topology.Base, Bytes: 16 << 10}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "open", ProcessID: "p", Kind: topology.Base, Bytes: 8 << 10, TTLSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	// An expired quote holds nothing but remains in the audit trail.
	if _, err := s.Quote(placement.QuoteRequest{QuoteID: "stale", ProcessID: "p", Kind: topology.Base, Bytes: 4096, TTLSeconds: 5}); err != nil {
		t.Fatal(err)
	}
	s.AdvanceClock(6)
	audit := s.Audit()
	if len(audit.Capacity) == 0 {
		t.Fatal("no capacity rows")
	}
	var row ledger.CapacityRow
	for _, r := range audit.Capacity {
		if r.Node == 0 && r.Kind == topology.Base {
			row = r
		}
	}
	cap0 := testkit.Topology().Nodes[0].Capacity[topology.Base]
	if row.Capacity != cap0 || row.Used != 16<<10 || row.Reserved != 8<<10 {
		t.Fatalf("row=%+v", row)
	}
	if row.Held != row.Used+row.Reserved || row.Free != cap0-row.Held {
		t.Fatalf("held/free mismatch row=%+v", row)
	}
	if len(audit.ExpiredQuotes) != 1 || audit.ExpiredQuotes[0] != "stale" {
		t.Fatalf("expired=%+v", audit.ExpiredQuotes)
	}
	states := map[string]ledger.QuoteState{}
	for _, q := range audit.Quotes {
		states[q.ID] = q.EffectiveState
	}
	if states["open"] != ledger.QuoteOffered || states["stale"] != ledger.QuoteExpired {
		t.Fatalf("states=%+v", states)
	}
}
