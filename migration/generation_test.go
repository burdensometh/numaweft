package migration_test

import (
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/topology"
)

// A batch planned against a released generation must mark the stale move
// blocked while every still-valid move in the same batch completes.
func TestStaleGenerationBlocksOnlyConflictingMove(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 3 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) != 3 {
		t.Fatalf("moves=%d", len(plan.Batch.Moves))
	}
	stale := r.Pages[0].ID
	// Release the first page and reallocate the same slot at generation 2.
	if _, err := s.ReleasePages([]ledger.PageID{stale}); err != nil {
		t.Fatal(err)
	}
	r2, err := s.Allocate(placement.Request{RequestID: "a2", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Pages[0].ID.Generation != 2 || r2.Pages[0].ID.Index != stale.Index {
		t.Fatalf("reallocated page=%+v, want same index at generation 2", r2.Pages[0].ID)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Conflicts != 1 || run.Blocked != 1 {
		t.Fatalf("run=%+v", run)
	}
	if run.Completed != 2 {
		t.Fatalf("valid moves were held back by the conflict: %+v", run)
	}
	batch, _ := s.Ledger().Batch("b")
	if batch.State != ledger.BatchBlocked {
		t.Fatalf("state=%s", batch.State)
	}
	if batch.Moves[0].Status != "blocked" {
		t.Fatalf("stale move status=%s error=%q", batch.Moves[0].Status, batch.Moves[0].Error)
	}
	for i := 1; i < 3; i++ {
		if batch.Moves[i].Status != "done" {
			t.Fatalf("move %d status=%s", i, batch.Moves[i].Status)
		}
	}
	// The new generation must not have been touched by the old batch.
	live, ok := s.Ledger().Page(r2.Pages[0].ID)
	if !ok || live.Node != 0 {
		t.Fatalf("reallocated page disturbed by stale batch: %+v", live)
	}
	// Retrying cannot resurrect or unblock the stale item.
	again, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if again.Completed != 0 || again.Conflicts != 0 || again.Blocked != 0 {
		t.Fatalf("blocked move was retried: %+v", again)
	}
}

// A move whose source node drifted (external relocation) is blocked on the
// identity check rather than applied to the wrong source.
func TestSourceDriftBlocksMove(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	// Move the backend only; ledger still claims node 0 so ledger-side source
	// matches, but backend Move rejects the source mismatch.
	if err := s.Backend().RelocateExternally(r.Pages[0].ID, 2); err != nil {
		t.Fatal(err)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 0 || run.Retriable != 1 {
		t.Fatalf("run=%+v", run)
	}
	page, _ := s.Ledger().Page(r.Pages[0].ID)
	if page.Node != 0 {
		t.Fatalf("ledger page moved despite backend source drift: node=%d", page.Node)
	}
}

// Reopening a checkpoint with a pending batch and a reallocated slot keeps
// the stale move blocked: an old page can never be resurrected.
func TestStaleBatchSurvivesReopen(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	stale := r.Pages[0].ID
	if _, err := s.ReleasePages([]ledger.PageID{stale}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a2", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	path := checkpointPath(t)
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	reopened, err := serviceReopen(t, path)
	if err != nil {
		t.Fatal(err)
	}
	// The old generation is gone for good.
	if _, ok := reopened.Ledger().Page(stale); ok {
		t.Fatal("released generation resurrected after reopen")
	}
	if got := reopened.Ledger().SlotGenerationAt(stale.Slot()); got != 2 {
		t.Fatalf("watermark after reopen=%d, want 2", got)
	}
	run, err := reopened.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Conflicts != 1 || run.Completed != 1 {
		t.Fatalf("run=%+v", run)
	}
}
