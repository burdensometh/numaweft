package service_test

import (
	"path/filepath"
	"testing"

	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

// directionalTopology is a v2 topology whose distances differ in each direction.
// It is used to prove that new plans take the new direction while old batches do
// not.
func directionalTopology(t *testing.T) topology.Topology {
	t.Helper()
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{
		0: {0: 10, 1: 12},
		1: {0: 40, 1: 10},
	}
	top, err := topology.New(nodes, d)
	if err != nil {
		t.Fatal(err)
	}
	return top
}

func v1Topology() topology.Topology {
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20}, 1: {0: 20, 1: 10}}
	top, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	top.Version = 1
	return top
}

// served builds a service whose topology is the legacy symmetric v1 shape.
func served(t *testing.T) *service.Service {
	t.Helper()
	s, err := service.New(v1Topology())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestUpgradePreservesCompletedWork proves that a batch which is partially run
// before the upgrade keeps every completed page (and its single charge) and
// finishes without re-billing completed moves.
func TestUpgradePreservesCompletedWork(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	a, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) != 4 {
		t.Fatalf("moves=%d", len(plan.Batch.Moves))
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 2, RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	before := s.Ledger().Billing()
	doneBefore := len(a.Pages)

	if _, err := s.UpgradeTopology(directionalTopology(t)); err != nil {
		t.Fatal(err)
	}
	// Nothing may be re-charged: billing totals are identical immediately after
	// the upgrade.
	after := s.Ledger().Billing()
	if len(before) != len(after) || before[0].Total != after[0].Total {
		t.Fatalf("billing changed across upgrade: before=%+v after=%+v", before, after)
	}

	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 2 || run.Blocked != 0 {
		t.Fatalf("run=%+v", run)
	}
	// The two moves completed before the upgrade are still marked done and were
	// not attempted again; the batch as a whole reports exactly 4 moved moves.
	b, _ := s.Ledger().Batch("b")
	var done int
	for _, m := range b.Moves {
		if m.Status == "done" {
			done++
		}
	}
	if done != 4 || b.State != ledger.BatchCompleted {
		t.Fatalf("done=%d state=%s moves=%+v", done, b.State, b.Moves)
	}
	rep := s.Verify("p")
	if !rep.Healthy || rep.ChargedBytes != rep.LedgerBytes || rep.LedgerBytes != uint64(doneBefore)*4096 {
		t.Fatalf("verify=%+v", rep)
	}
}

// TestUpgradeKeepsOldBatchOnOldDistance proves that an in-flight batch keeps
// being evaluated against the frozen v1 distances, while a plan created after
// the upgrade records the new directional matrix.
func TestUpgradeKeepsOldBatchOnOldDistance(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 * 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "old", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpgradeTopology(directionalTopology(t)); err != nil {
		t.Fatal(err)
	}
	oldBatch, _ := s.Ledger().Batch("old")
	if oldBatch.DistanceVersion != 1 {
		t.Fatalf("old batch distance version=%d", oldBatch.DistanceVersion)
	}
	if d := oldBatch.DistanceBasis[0][1]; d != 20 {
		t.Fatalf("old basis 0->1=%d, want symmetric 20", d)
	}

	// A newly planned batch must adopt the directional v2 basis.
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "new", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true, Reason: "post-upgrade"}); err != nil {
		t.Fatal(err)
	}
	newBatch, _ := s.Ledger().Batch("new")
	if newBatch.DistanceVersion != 2 {
		t.Fatalf("new batch distance version=%d", newBatch.DistanceVersion)
	}
	if d := newBatch.DistanceBasis[0][1]; d != 12 {
		t.Fatalf("new basis 0->1=%d, want directional 12", d)
	}
}

// TestUpgradeBlocksUnknownTarget proves that a future move whose target is not
// described by the upgraded topology is explicitly blocked rather than guessed.
func TestUpgradeBlocksUnknownTarget(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}

	// Upgrade to a topology that only declares node 0. Node 1, the batch target,
	// is now unknown and must not be invented.
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	next, err := topology.New(nodes, map[int]map[int]uint32{0: {0: 10}})
	if err != nil {
		t.Fatal(err)
	}
	next.Version = 2
	receipt, err := s.UpgradeTopology(next)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.Blocked) != 1 {
		t.Fatalf("blocked=%+v", receipt.Blocked)
	}
	b, _ := s.Ledger().Batch("b")
	if b.Moves[0].Status != "blocked" || b.State == ledger.BatchCompleted {
		t.Fatalf("batch=%+v", b)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 0 || run.Blocked != 0 {
		// The only move is already terminal (blocked at upgrade); the run is a
		// no-op that leaves it blocked rather than attempting or guessing.
		t.Fatalf("run=%+v", run)
	}
}

// TestUpgradeRejectsUndescribedNode proves that the decoder refuses to build a
// topology whose distance data names a node it does not declare. There is no
// fallback value and no guess.
func TestUpgradeRejectsUndescribedNode(t *testing.T) {
	raw := []byte(`{"version":2,"epoch":1,"nodes":[{"id":0,"cpus":[0],"tier":"dram","base_capacity":65536,"huge_capacity":8388608}],"distances":[{"from":0,"to":0,"value":10},{"from":0,"to":7,"value":20},{"from":7,"to":0,"value":20}]}`)
	if _, err := topology.Decode(raw); err == nil {
		t.Fatal("expected unknown-node rejection")
	}
	v1 := []byte(`{"version":1,"nodes":[{"id":0,"cpus":[0],"tier":"dram","base_capacity":65536,"huge_capacity":8388608}],"distance_matrix":{"0":{"0":10,"5":20}}}`)
	if _, err := topology.Decode(v1); err == nil {
		t.Fatal("expected v1 unknown-node rejection")
	}
}

// TestFailedUpgradeLeavesCheckpointUsable proves that if the upgrade target is
// invalid the original checkpoint still reopens unchanged.
func TestFailedUpgradeLeavesCheckpointUsable(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}

	// An invalid target topology must be rejected before any checkpoint rewrite.
	bad, _ := topology.New([]topology.Node{{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 65536, topology.Huge: 8388608}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}}}, map[int]map[int]uint32{0: {0: 10}})
	bad.Version = 3
	if _, _, err := service.UpgradeCheckpoint(path, bad); err == nil {
		t.Fatal("expected invalid-target rejection")
	}
	// The v1 checkpoint is still valid and startable.
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatalf("original checkpoint no longer starts: %v", err)
	}
	if reopened.Topology().Version != 1 {
		t.Fatalf("version changed to %d", reopened.Topology().Version)
	}
	rep := reopened.Verify("p")
	if !rep.Healthy || rep.LedgerBytes != 4096 {
		t.Fatalf("verify=%+v", rep)
	}
}

// TestUpgradeCheckpointRoundTrip proves the happy path: load a v1 checkpoint,
// promote it, rewrite it, and reopen the upgraded file with the same ledger.
func TestUpgradeCheckpointRoundTrip(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 * 4096}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	upgraded, receipt, err := service.UpgradeCheckpoint(path, directionalTopology(t))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.FromVersion != 1 || receipt.ToVersion != 2 {
		t.Fatalf("receipt=%+v", receipt)
	}
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Topology().Version != 2 {
		t.Fatalf("version=%d", reopened.Topology().Version)
	}
	if d, _ := reopened.Topology().Distance(0, 1); d != 12 {
		t.Fatalf("0->1=%d, want directional 12", d)
	}
	if d, _ := reopened.Topology().Distance(1, 0); d != 40 {
		t.Fatalf("1->0=%d, want directional 40", d)
	}
	if len(reopened.Ledger().AllPages()) != len(upgraded.Ledger().AllPages()) {
		t.Fatal("ledger changed across checkpoint rewrite")
	}
}

// TestUpgradedCheckpointKeepsFrozenBasis proves that the frozen v1 basis and the
// already-completed moves survive a checkpoint/reopen cycle: the reopened batch
// still runs on the original distances and does not re-attempt done moves.
func TestUpgradedCheckpointKeepsFrozenBasis(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 3 * 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 1, RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpgradeTopology(directionalTopology(t)); err != nil {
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
	b, _ := resumed.Ledger().Batch("b")
	if b.DistanceBasis[0][1] != 20 {
		t.Fatalf("frozen basis lost: %d", b.DistanceBasis[0][1])
	}
	run, err := resumed.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 2 {
		t.Fatalf("run=%+v", run)
	}
	rep := resumed.Verify("p")
	if !rep.Healthy || rep.ChargedBytes != 3*4096 {
		t.Fatalf("verify=%+v", rep)
	}
}

// TestLegacyBatchFrozenOnUpgrade simulates a batch that predates this change:
// it carries no recorded distance basis, as a checkpoint written by an older
// build would. Upgrading must freeze the pre-upgrade symmetric distances onto
// it rather than letting it drift onto the new directional matrix.
func TestLegacyBatchFrozenOnUpgrade(t *testing.T) {
	s := served(t)
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 * 4096}); err != nil {
		t.Fatal(err)
	}
	// Hand-build a legacy batch (no basis, one already-completed move).
	pages := s.Ledger().PagesForProcess("p")
	proc, _ := s.Ledger().Process("p")
	legacy := ledger.MigrationBatch{
		ID: "legacy", ProcessID: "p", State: ledger.BatchRunning, PolicyGeneration: proc.PolicyGeneration,
		Moves: []ledger.Move{
			{Page: pages[0].ID, From: 0, To: 1, Bytes: 4096, Status: "pending"},
			{Page: pages[1].ID, From: 0, To: 1, Bytes: 4096, Status: "pending"},
		},
	}
	if err := s.Ledger().PutBatch(legacy); err != nil {
		t.Fatal(err)
	}
	receipt, err := s.UpgradeTopology(directionalTopology(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(receipt.FrozenBatches) != 1 || receipt.FrozenBatches[0] != "legacy" {
		t.Fatalf("frozen=%v", receipt.FrozenBatches)
	}
	b, _ := s.Ledger().Batch("legacy")
	if b.DistanceVersion != 1 || b.DistanceBasis[0][1] != 20 {
		t.Fatalf("legacy basis version=%d d=%d", b.DistanceVersion, b.DistanceBasis[0][1])
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "legacy", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 2 || run.Blocked != 0 {
		t.Fatalf("run=%+v", run)
	}
}
