package service_test

import (
	"path/filepath"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

func allocatedService(t *testing.T, pages int) *service.Service {
	t.Helper()
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: uint64(pages) * 4096}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReleaseAndReallocateGenerationLifecycle(t *testing.T) {
	s := allocatedService(t, 2)
	pages := s.Ledger().PagesForProcess("p")
	stale := pages[0].ID

	receipt, err := s.ReleasePages([]ledger.PageID{stale})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Bytes != 4096 || receipt.Charges != 4096 {
		t.Fatalf("receipt=%+v", receipt)
	}
	// Ledger, backend and charges all drop the page together.
	if _, ok := s.Ledger().Page(stale); ok {
		t.Fatal("ledger still holds released page")
	}
	for _, o := range s.Backend().Observe("p") {
		if o.Page.String() == stale.String() {
			t.Fatal("backend still holds released page")
		}
	}
	if report := s.Verify("p"); !report.Healthy {
		t.Fatalf("unhealthy after release: %+v", report.Issues)
	}
	// Reallocation at the same index must use a strictly higher generation.
	r, err := s.Allocate(placement.Request{RequestID: "a2", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if r.Pages[0].ID.Generation != 2 {
		t.Fatalf("generation=%d, want 2", r.Pages[0].ID.Generation)
	}
	if report := s.Verify("p"); !report.Healthy {
		t.Fatalf("unhealthy after reallocation: %+v", report.Issues)
	}
}

func TestReleaseRejectsStaleAndUnknownPages(t *testing.T) {
	s := allocatedService(t, 1)
	live := s.Ledger().PagesForProcess("p")[0].ID

	stale := live
	stale.Generation = 99
	if _, err := s.ReleasePages([]ledger.PageID{stale}); err == nil {
		t.Fatal("expected conflict releasing a stale generation")
	}
	unknown := live
	unknown.Index = 42
	if _, err := s.ReleasePages([]ledger.PageID{unknown}); err == nil {
		t.Fatal("expected error releasing an unknown page")
	}
	if _, ok := s.Ledger().Page(live); !ok {
		t.Fatal("failed releases must not mutate state")
	}
	if len(s.Backend().Observe("p")) != 1 {
		t.Fatal("backend mutated by failed release")
	}
}

func TestReopenDoesNotResurrectReleasedPages(t *testing.T) {
	s := allocatedService(t, 2)
	pages := s.Ledger().PagesForProcess("p")
	stale := make([]ledger.PageID, 0, len(pages))
	for _, p := range pages {
		stale = append(stale, p.ID)
	}
	if _, err := s.ReleasePages(stale); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a2", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 * 4096}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range stale {
		if _, ok := reopened.Ledger().Page(id); ok {
			t.Fatalf("old generation %s resurrected after reopen", id.String())
		}
		if got := reopened.Ledger().SlotGenerationAt(id.Slot()); got != 2 {
			t.Fatalf("watermark after reopen=%d, want 2", got)
		}
	}
	if report := reopened.Verify("p"); !report.Healthy {
		t.Fatalf("reopened state unhealthy: %+v", report.Issues)
	}
	// A fresh plan against the reopened state targets the new generation.
	plan, err := reopened.PlanMigration(migration.PlanRequest{BatchID: "b2", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) == 0 {
		t.Fatal("expected moves in the fresh plan")
	}
	for _, m := range plan.Batch.Moves {
		if m.Page.Generation != 2 {
			t.Fatalf("new plan references stale page %s", m.Page.String())
		}
	}
}

func TestReopenRejectsOrphanResidency(t *testing.T) {
	s := allocatedService(t, 1)
	page := s.Ledger().PagesForProcess("p")[0]
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	raw, err := readJSON(path)
	if err != nil {
		t.Fatal(err)
	}
	residency := raw["residency"].(map[string]any)
	obsPages := residency["pages"].([]any)
	orphan := cloneMap(obsPages[0].(map[string]any))
	orphanPage := orphan["page"].(map[string]any)
	orphanPage["generation"] = float64(page.ID.Generation + 1)
	obsPages = append(obsPages, orphan)
	residency["pages"] = obsPages
	if err := rewriteCheckpointWithChecksum(t, path, raw); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reopen(path); err == nil {
		t.Fatal("expected reopen to reject backend residency with no ledger owner")
	}
}
