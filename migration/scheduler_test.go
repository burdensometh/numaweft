package migration_test

import (
	"testing"
	"time"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/topology"
)

type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

func TestSchedulerRetiresBlockedBatchWithoutSpinning(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 3 * 4096})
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
	budget := migration.Budget{BytesPerSecond: 1 << 30, BurstBytes: 1 << 30, MaxConcurrent: 1, RetryDelay: time.Millisecond}
	sched, err := migration.NewScheduler(s.MigrationEngine(), budget)
	if err != nil {
		t.Fatal(err)
	}
	clock := fixedClock{at: time.Unix(1, 0)}
	sched.SetClock(clock)
	if _, err := sched.Submit("b", 0); err != nil {
		t.Fatal(err)
	}
	first := sched.Tick()
	if len(first.Runs) != 1 || first.Runs["b"].Conflicts != 1 || first.Runs["b"].Completed != 2 {
		t.Fatalf("first tick=%+v", first)
	}
	if len(first.Completed) != 1 || first.Completed[0] != "b" {
		t.Fatalf("blocked batch not retired: completed=%v", first.Completed)
	}
	if len(sched.Queue()) != 0 {
		t.Fatalf("batch still queued: %+v", sched.Queue())
	}
	// A second tick must not reselect or reattempt the retired batch.
	second := sched.Tick()
	if len(second.Selected) != 0 || len(second.Runs) != 0 {
		t.Fatalf("retired batch spun again: %+v", second)
	}
	batch, _ := s.Ledger().Batch("b")
	if batch.State != ledger.BatchBlocked {
		t.Fatalf("state=%s, want blocked", batch.State)
	}
}
