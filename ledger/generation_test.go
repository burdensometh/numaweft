package ledger_test

import (
	"errors"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/topology"
)

func newCommittedPage(t *testing.T, s *ledger.Store, gen uint64) ledger.Page {
	t.Helper()
	if err := s.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateMapping(ledger.Mapping{ID: "m", ProcessID: "p", Kind: topology.Base, Length: 4096, PageSize: 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(ledger.Reservation{ID: "r", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	id := ledger.PageID{ProcessID: "p", MappingID: "m", Index: 0, Generation: gen}
	pages, err := s.CommitPages("r", []ledger.Page{{ID: id, Node: 0, Kind: topology.Base, Bytes: 4096}})
	if err != nil {
		t.Fatalf("commit gen %d: %v", gen, err)
	}
	return pages[0]
}

func TestReleaseUpdatesLedgerAndCharges(t *testing.T) {
	s := ledger.New()
	page := newCommittedPage(t, s, 1)
	receipt, err := s.ReleasePages([]ledger.PageID{page.ID})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Bytes != 4096 || receipt.Charges != 4096 || len(receipt.Released) != 1 {
		t.Fatalf("receipt=%+v", receipt)
	}
	if _, ok := s.Page(page.ID); ok {
		t.Fatal("page still present after release")
	}
	if got := s.SlotGenerationAt(page.ID.Slot()); got != 1 {
		t.Fatalf("watermark=%d, want 1 retained", got)
	}
	if rows := s.Billing(); len(rows) != 0 {
		t.Fatalf("billing still charges released pages: %+v", rows)
	}
	if u := s.Usage(0, topology.Base); u.Used != 0 {
		t.Fatalf("usage after release=%+v", u)
	}
}

func TestReleaseIsAtomic(t *testing.T) {
	s := ledger.New()
	page := newCommittedPage(t, s, 1)
	stale := page.ID
	stale.Generation = 99
	if _, err := s.ReleasePages([]ledger.PageID{page.ID, stale}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("want conflict, got %v", err)
	}
	if _, ok := s.Page(page.ID); !ok {
		t.Fatal("valid page was removed despite failed batch release")
	}
}

func TestReleasedSlotRejectsOldGeneration(t *testing.T) {
	s := ledger.New()
	page := newCommittedPage(t, s, 1)
	if _, err := s.ReleasePages([]ledger.PageID{page.ID}); err != nil {
		t.Fatal(err)
	}
	// Releasing the old generation again must report the watermark, not
	// silently succeed against a recycled slot.
	if _, err := s.ReleasePages([]ledger.PageID{page.ID}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("want conflict on stale release, got %v", err)
	}
	// A new reservation on the same slot: gen 1 is now stale, only gen 2 commits.
	if _, err := s.Reserve(ledger.Reservation{ID: "r2", ProcessID: "p", Node: 1, Kind: topology.Base, Bytes: 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	oldGen := page.ID
	if _, err := s.CommitPages("r2", []ledger.Page{{ID: oldGen, Node: 1, Kind: topology.Base, Bytes: 4096}}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("want conflict committing gen 1, got %v", err)
	}
	if _, err := s.Reserve(ledger.Reservation{ID: "r3", ProcessID: "p", Node: 1, Kind: topology.Base, Bytes: 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	newGen := oldGen
	newGen.Generation = 2
	committed, err := s.CommitPages("r3", []ledger.Page{{ID: newGen, Node: 1, Kind: topology.Base, Bytes: 4096}})
	if err != nil {
		t.Fatalf("commit gen 2: %v", err)
	}
	if committed[0].Charge != 4096 {
		t.Fatalf("charge=%d", committed[0].Charge)
	}
	if got := s.SlotGenerationAt(newGen.Slot()); got != 2 {
		t.Fatalf("watermark=%d, want 2", got)
	}
}

func TestCreateMappingReopensWithSameShape(t *testing.T) {
	s := ledger.New()
	page := newCommittedPage(t, s, 1)
	if _, err := s.ReleasePages([]ledger.PageID{page.ID}); err != nil {
		t.Fatal(err)
	}
	same := ledger.Mapping{ID: "m", ProcessID: "p", Kind: topology.Base, Length: 4096, PageSize: 4096}
	if err := s.CreateMapping(same); err != nil {
		t.Fatalf("same-shape recreate: %v", err)
	}
	larger := same
	larger.Length = 8192
	if err := s.CreateMapping(larger); err == nil {
		t.Fatal("expected shape conflict when growing an existing mapping")
	}
	otherKind := same
	otherKind.Kind = topology.Huge
	if err := s.CreateMapping(otherKind); err == nil {
		t.Fatal("expected conflict when changing mapping kind")
	}
}

func TestAuditFlagsStaleBatchGeneration(t *testing.T) {
	s := ledger.New()
	page := newCommittedPage(t, s, 1)
	batch := ledger.MigrationBatch{
		ID: "b", ProcessID: "p", State: ledger.BatchPlanned,
		Moves: []ledger.Move{{Page: page.ID, From: 0, To: 1, Bytes: 4096, Status: "pending"}},
	}
	if err := s.PutBatch(batch); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReleasePages([]ledger.PageID{page.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(ledger.Reservation{ID: "r2", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	next := page.ID
	next.Generation = 2
	if _, err := s.CommitPages("r2", []ledger.Page{{ID: next, Node: 0, Kind: topology.Base, Bytes: 4096}}); err != nil {
		t.Fatal(err)
	}
	audit := s.Audit(testkit.Topology())
	var codes []string
	for _, issue := range audit.Issues {
		codes = append(codes, issue.Code)
		if issue.Code == "batch-stale-generation" && !issue.Repairable {
			t.Fatal("stale generation issue should be repairable by replanning")
		}
	}
	if !contains(codes, "batch-stale-generation") {
		t.Fatalf("expected batch-stale-generation issue, got %+v", audit.Issues)
	}
	for _, issue := range audit.Issues {
		if issue.Code == "page-generation" {
			t.Fatalf("live page failed watermark check: %+v", issue)
		}
	}
}

func contains(in []string, want string) bool {
	for _, v := range in {
		if v == want {
			return true
		}
	}
	return false
}
