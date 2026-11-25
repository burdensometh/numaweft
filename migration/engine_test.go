package migration_test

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

func allocated(t *testing.T, pages int) *service.Service {
	t.Helper()
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: uint64(pages) * 4096})
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range r.Pages {
		if err := s.Ledger().SetHotness(p.ID, uint64(100-i)); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestPartialFailureDoesNotSkip(t *testing.T) {
	s := allocated(t, 3)
	s.Backend().InjectMoveFailure(2, "second move fails")
	plan, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) != 3 {
		t.Fatalf("moves=%d", len(plan.Batch.Moves))
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Retriable != 1 || run.Completed != 2 {
		t.Fatalf("run=%+v", run)
	}
	again, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if again.Batch.State != ledger.BatchCompleted {
		t.Fatalf("state=%s", again.Batch.State)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Node != 1 {
			t.Fatalf("page on %d", p.Node)
		}
	}
}

func TestPinnedPageBlocksRebind(t *testing.T) {
	s := allocated(t, 2)
	pages := s.Ledger().PagesForProcess("p")
	if err := s.Ledger().SetPinned(pages[0].ID, true); err != nil {
		t.Fatal(err)
	}
	r, err := s.Rebind("p", []int{1}, "rb")
	if err != nil {
		t.Fatal(err)
	}
	if r.StrandedBytes != 4096 || r.MovableBytes != 4096 {
		t.Fatalf("receipt=%+v", r)
	}
	if r.Process.State != ledger.ProcessDegraded {
		t.Fatalf("state=%s", r.Process.State)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "rb", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 1 {
		t.Fatalf("run=%+v", run)
	}
}

func TestInterruptedMigrationEquivalent(t *testing.T) {
	continuous := allocated(t, 4)
	_, _ = continuous.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if _, err := continuous.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	interrupted := allocated(t, 4)
	_, _ = interrupted.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	part, err := interrupted.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 2, RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if part.Completed != 2 {
		t.Fatalf("part=%+v", part)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := interrupted.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	resumed, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resumed.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	a := continuous.Verify("p")
	b := resumed.Verify("p")
	if !a.Healthy || !b.Healthy || a.LedgerBytes != b.LedgerBytes || a.ChargedBytes != b.ChargedBytes {
		t.Fatalf("continuous=%+v resumed=%+v", a, b)
	}
	ap := continuous.Ledger().PagesForProcess("p")
	bp := resumed.Ledger().PagesForProcess("p")
	for i := range ap {
		if ap[i].Node != bp[i].Node {
			t.Fatalf("page %d differs", i)
		}
	}
}

func BenchmarkPlanner(b *testing.B) {
	for n := 0; n < b.N; n++ {
		s := testkit.Service()
		_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}})
		_, _ = s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 64 << 10})
		_, _ = s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1, 2}, IncludeCold: true})
	}
}
