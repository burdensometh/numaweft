package migration_test

import (
	"path/filepath"
	"testing"

	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

// promoTopology gives node 0 and node 1 enough base and huge capacity to hold
// several 2 MiB groups, which the default testkit topology does not.
func promoTopology() topology.Topology {
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 32 << 20, topology.Huge: 32 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 32 << 20, topology.Huge: 32 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20}, 1: {0: 21, 1: 10}}
	t, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	return t
}

// allocBase allocates n base pages on node 0 (via CPU 0 affinity) and returns
// the service plus the receipt.
func allocBase(t *testing.T, n int) (*service.Service, placement.Receipt) {
	t.Helper()
	s, err := service.New(promoTopology())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: uint64(n) * 4096})
	if err != nil {
		t.Fatal(err)
	}
	return s, r
}

func TestPromoteContiguousAlignedGroup(t *testing.T) {
	s, _ := allocBase(t, 512) // 2 MiB of base pages
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if promo.Promoted != 1 || promo.Released != 2<<20 || promo.Charged != 2<<20 {
		t.Fatalf("promo=%+v", promo)
	}
	pages := s.Ledger().PagesForProcess("p")
	if len(pages) != 1 || pages[0].Kind != topology.Huge || pages[0].Bytes != 2<<20 {
		t.Fatalf("pages=%+v", pages)
	}
	groups := s.Groups("p")
	if len(groups) != 1 || len(groups[0].Members) != 512 {
		t.Fatalf("groups=%+v", groups)
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
	// Base charge is released and the huge charge is raised: totals must match
	// the huge page only.
	audit := s.Ledger().Audit(s.Topology())
	if audit.Usage[ledger.ChargeKey{Node: 0, Kind: topology.Base}].Used != 0 {
		t.Fatalf("base usage not released: %+v", audit.Usage)
	}
	if audit.Usage[ledger.ChargeKey{Node: 0, Kind: topology.Huge}].Used != 2<<20 {
		t.Fatalf("huge usage not charged: %+v", audit.Usage)
	}
}

func TestPromoteRejectsPinned(t *testing.T) {
	s, r := allocBase(t, 512)
	if err := s.Ledger().SetPinned(r.Pages[10].ID, true); err != nil {
		t.Fatal(err)
	}
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if promo.Promoted != 0 || promo.Ineligible != 1 {
		t.Fatalf("promo=%+v", promo)
	}
	if len(s.Groups("p")) != 0 {
		t.Fatal("pinned group was promoted")
	}
	// The original group must still be usable.
	if len(s.Ledger().PagesForProcess("p")) != 512 {
		t.Fatal("base group disappeared")
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
}

func TestPromoteIncompleteRunStaysUsable(t *testing.T) {
	s, _ := allocBase(t, 256) // 1 MiB: half a huge page
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if promo.Promoted != 0 || promo.Ineligible != 1 || promo.Skipped[0].Reason != "incomplete-run" {
		t.Fatalf("promo=%+v", promo)
	}
	if len(s.Ledger().PagesForProcess("p")) != 256 {
		t.Fatal("base pages changed")
	}
}

func TestDemoteRestoresUsableGroup(t *testing.T) {
	s, _ := allocBase(t, 512)
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := s.Demote(migration.DemoteRequest{GroupID: promo.Groups[0].GroupID})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Restored) != 512 {
		t.Fatalf("demote=%+v", out)
	}
	pages := s.Ledger().PagesForProcess("p")
	if len(pages) != 512 {
		t.Fatalf("pages=%d", len(pages))
	}
	for _, p := range pages {
		if p.Kind != topology.Base || p.Node != 0 {
			t.Fatalf("page=%+v", p)
		}
		// Fresh generations: no restored page may reuse the identity that a
		// stale plan could still reference (generation 1 original).
		if p.ID.Generation == 1 {
			t.Fatalf("restored page reused generation 1: %+v", p)
		}
	}
	if len(s.Groups("p")) != 0 {
		t.Fatal("group survived demotion")
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
}

func TestStaleMigrationPlanCannotTouchPromotedPages(t *testing.T) {
	s, _ := allocBase(t, 512)
	plan, err := s.PlanMigration(migration.PlanRequest{BatchID: "stale", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) != 512 {
		t.Fatalf("moves=%d", len(plan.Batch.Moves))
	}
	if _, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"}); err != nil {
		t.Fatal(err)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "stale", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 0 {
		t.Fatalf("stale plan moved promoted pages: %+v", run)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Kind != topology.Huge || p.Node != 0 {
			t.Fatalf("page mutated: %+v", p)
		}
	}
	// The plan is blocked, not silently dropped: every item reports a reason.
	for _, m := range run.Batch.Moves {
		if m.Status != "blocked" && m.Status != "done" {
			t.Fatalf("move not blocked: %+v", m)
		}
	}
}

func TestReopenKeepsOneLiveResidency(t *testing.T) {
	s, _ := allocBase(t, 512)
	if _, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	resumed, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	if groups := resumed.Groups("p"); len(groups) != 1 {
		t.Fatalf("groups=%+v", groups)
	}
	observed := resumed.Backend().Observe("p")
	if len(observed) != 1 || observed[0].Kind != topology.Huge {
		t.Fatalf("residency=%+v", observed)
	}
	if rep := resumed.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
	// A demotion after reopen still produces a usable base group.
	groups := resumed.Groups("p")
	out, err := resumed.Demote(migration.DemoteRequest{GroupID: groups[0].ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Restored) != 512 {
		t.Fatalf("demote=%+v", out)
	}
	if rep := resumed.Verify("p"); !rep.Healthy {
		t.Fatalf("verify after demote=%+v", rep)
	}
}

func TestPromoteSkipsSplitAcrossNodes(t *testing.T) {
	s, _ := allocBase(t, 512)
	// Relocate one page of the first 2 MiB run to node 1, both in the ledger
	// and the backend, and keep the ledger page generation stable (a real move
	// preserves the page identity).
	page := s.Ledger().PagesForProcess("p")[7]
	plan, err := s.PlanMigration(migration.PlanRequest{BatchID: "one", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	// Narrow the batch to the single page so exactly one page crosses nodes.
	batch := plan.Batch
	batch.Moves = []ledger.Move{{Page: page.ID, From: page.Node, To: 1, Bytes: page.Bytes, Status: "pending"}}
	if err := s.Ledger().UpdateBatch(batch); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "one", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Backend().RelocateExternally(page.ID, 1); err != nil {
		t.Fatal(err)
	}
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if promo.Promoted != 0 || len(promo.Skipped) == 0 || promo.Skipped[0].Reason != "split-across-nodes" {
		t.Fatalf("promo=%+v", promo)
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
}

func TestPromoteDryRunDoesNotMutate(t *testing.T) {
	s, _ := allocBase(t, 512)
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m", DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if promo.Promoted != 1 || promo.Groups[0].Page.String() != "//0@0" {
		t.Fatalf("promo=%+v", promo)
	}
	if len(s.Ledger().PagesForProcess("p")) != 512 || len(s.Groups("p")) != 0 {
		t.Fatal("dry run mutated the ledger")
	}
}

func TestStalePlanCannotTouchRepromotedIncarnation(t *testing.T) {
	s, _ := allocBase(t, 512)
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	oldHuge := promo.Groups[0].Page
	// Plan a migration of the huge page. Block it from running by leaving it
	// pending; then demote and re-promote so a new huge incarnation exists.
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "huge", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Demote(migration.DemoteRequest{GroupID: promo.Groups[0].GroupID}); err != nil {
		t.Fatal(err)
	}
	again, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if again.Groups[0].Page == oldHuge {
		t.Fatalf("re-promotion reused the old huge incarnation: %+v", oldHuge)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "huge", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 0 {
		t.Fatalf("stale huge plan moved the new incarnation: %+v", run)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Node != 0 {
			t.Fatalf("page moved by stale plan: %+v", p)
		}
	}
}

func TestPromoteIsIdempotent(t *testing.T) {
	s, _ := allocBase(t, 512)
	first, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if second.Promoted != 1 || !second.Groups[0].Existing || second.Groups[0].Page != first.Groups[0].Page {
		t.Fatalf("first=%+v second=%+v", first, second)
	}
	if len(s.Ledger().PagesForProcess("p")) != 1 {
		t.Fatal("promotion duplicated pages")
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
}

func TestPromotedHugePageMigrationMovesGroup(t *testing.T) {
	s, _ := allocBase(t, 512)
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "mv", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "mv", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	groups := s.Groups("p")
	if len(groups) != 1 || groups[0].Node != 1 {
		t.Fatalf("group did not follow huge page: %+v", groups)
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify=%+v", rep)
	}
	out, err := s.Demote(migration.DemoteRequest{GroupID: promo.Groups[0].GroupID})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Restored) != 512 {
		t.Fatalf("demote=%+v", out)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Node != 1 {
			t.Fatalf("demoted page on wrong node: %+v", p)
		}
	}
	if rep := s.Verify("p"); !rep.Healthy {
		t.Fatalf("verify after demote=%+v", rep)
	}
}

func TestPromotionBackendFailureRollsBack(t *testing.T) {
	s, _ := allocBase(t, 512)
	// Remove the source residency from the backend so the atomic replace fails;
	// the ledger must roll back and the base pages must remain live there.
	first := s.Ledger().PagesForProcess("p")[0]
	if err := s.Backend().DropPage(first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"}); err == nil {
		t.Fatal("expected promotion failure")
	}
	if len(s.Groups("p")) != 0 {
		t.Fatal("failed promotion left a group")
	}
	if n := len(s.Ledger().PagesForProcess("p")); n != 512 {
		t.Fatalf("ledger pages=%d, want 512", n)
	}
}

func TestDemotionBackendFailureKeepsGroup(t *testing.T) {
	s, _ := allocBase(t, 512)
	promo, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	huge := promo.Groups[0].Page
	if err := s.Backend().DropPage(huge); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Demote(migration.DemoteRequest{GroupID: promo.Groups[0].GroupID}); err == nil {
		t.Fatal("expected demotion failure")
	}
	groups := s.Groups("p")
	if len(groups) != 1 || groups[0].Page != huge {
		t.Fatalf("group not restored after failed demotion: %+v", groups)
	}
	if _, ok := s.Ledger().Page(huge); !ok {
		t.Fatal("huge page not restored in ledger")
	}
	if n := len(s.Ledger().PagesForProcess("p")); n != 1 {
		t.Fatalf("ledger pages=%d, want 1", n)
	}
}

func TestPromotionBillingSwitchesKind(t *testing.T) {
	s, _ := allocBase(t, 512)
	if _, err := s.Promote(migration.PromoteRequest{ProcessID: "p", MappingID: "m"}); err != nil {
		t.Fatal(err)
	}
	rows := s.Ledger().Billing()
	if len(rows) != 1 {
		t.Fatalf("rows=%+v", rows)
	}
	byNode := rows[0].ByNode[0]
	if byNode[topology.Base] != 0 {
		t.Fatalf("base still billed: %+v", rows[0])
	}
	if byNode[topology.Huge] != 2<<20 || rows[0].Total != 2<<20 {
		t.Fatalf("huge not billed: %+v", rows[0])
	}
}
