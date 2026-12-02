package migration_test

import (
	"path/filepath"
	"strconv"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/service"
	"numaweft/topology"
	"numaweft/verify"
)

// nw04Setup builds the standard 3-node testkit topology with one process that
// owns n base pages (n*4096 bytes) allocated on node 0.
func nw04Setup(t *testing.T, allowed []int, pages int) *service.Service {
	t.Helper()
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: allowed}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{
		RequestID: "a", ProcessID: "p", MappingID: "m",
		Kind: topology.Base, Bytes: uint64(pages) * 4096,
	})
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

func nw04BatchPages(t *testing.T, s *service.Service, batchID string) []ledger.Move {
	t.Helper()
	b, ok := s.Ledger().Batch(batchID)
	if !ok {
		t.Fatalf("batch %s missing", batchID)
	}
	return b.Moves
}

// The core guarantee: partially executed batch, dead target, replan preserves
// completed receipts and moved_bytes, reroutes the rest by current allowed
// nodes / capacity / directed distance, and a second replan is stable.
func TestNW04ReplanPreservesDoneAndReroutes(t *testing.T) {
	s := nw04Setup(t, []int{0, 1, 2}, 4)
	if _, err := s.PlanMigration(migration.PlanRequest{
		BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true,
	}); err != nil {
		t.Fatal(err)
	}
	part, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 2, RetryFailures: true})
	if err != nil || part.Completed != 2 || part.MovedBytes != 8192 {
		t.Fatalf("partial run=%+v err=%v", part, err)
	}
	before := nw04BatchPages(t, s, "b")
	if before[0].Status != "done" || before[1].Status != "done" {
		t.Fatalf("expected first two moves done: %+v", before)
	}

	// Target node 1 goes offline and the process policy narrows to {1,2}.
	if err := s.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ledger().SetAllowedNodes("p", []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	// Without replan the run path refuses the policy generation change.
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b"}); err == nil {
		t.Fatal("expected policy-generation error before replan")
	}

	rp, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Kept != 2 || rp.Rerouted != 2 || rp.Reaffirmed != 0 || rp.Blocked != 0 {
		t.Fatalf("replan counters=%+v items=%+v", rp, rp.Items)
	}
	if rp.KeptBytes != 8192 || rp.Batch.MovedBytes != 8192 {
		t.Fatalf("moved bytes must stay at completed total: kept=%d batch=%d", rp.KeptBytes, rp.Batch.MovedBytes)
	}
	if rp.Batch.PolicyGeneration != 2 || rp.Batch.TopologyEpoch != 2 || rp.Batch.ReplanCount != 1 {
		t.Fatalf("batch metadata=%+v", rp.Batch)
	}
	moves := rp.Batch.Moves
	// Completed items are byte-for-byte the original receipts.
	for i := 0; i < 2; i++ {
		if moves[i] != before[i] {
			t.Fatalf("done move %d changed:\nbefore=%+v\nafter =%+v", i, before[i], moves[i])
		}
	}
	// The dead target 1 is filtered; node 2 is the only remaining candidate
	// and is selected via directed distance from the pages' current node 0.
	for i := 2; i < 4; i++ {
		if moves[i].To != 2 || moves[i].From != 0 || moves[i].Status != "pending" || moves[i].Error != "" {
			t.Fatalf("rerouted move %d = %+v", i, moves[i])
		}
		if rp.Items[i].Outcome != "rerouted" {
			t.Fatalf("item %d outcome=%q", i, rp.Items[i].Outcome)
		}
	}

	// Repeating the replan is stable: routes are reaffirmed, counters do not
	// accumulate and moved_bytes is untouched.
	rp2, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b", Reason: "second"})
	if err != nil {
		t.Fatal(err)
	}
	if rp2.Reaffirmed != 2 || rp2.Rerouted != 0 || rp2.Batch.ReplanCount != 2 {
		t.Fatalf("second replan=%+v", rp2)
	}
	if rp2.Batch.MovedBytes != 8192 || rp2.Batch.Moves[2].To != 2 || rp2.Batch.Moves[3].To != 2 {
		t.Fatalf("second replan mutated accounting/routes: %+v", rp2.Batch)
	}

	// Execute the rerouted remainder; the preserved 8192 must not be counted again.
	fin, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if fin.Completed != 2 || fin.MovedBytes != 8192 {
		t.Fatalf("final run=%+v", fin)
	}
	final := nw04BatchPages(t, s, "b")
	if final[len(final)-1].Status != "done" || rp2.Batch.MovedBytes != 8192 {
		t.Fatal("receipt snapshot changed unexpectedly")
	}
	b, _ := s.Ledger().Batch("b")
	if b.State != ledger.BatchCompleted || b.MovedBytes != 16384 {
		t.Fatalf("batch final state=%s moved=%d", b.State, b.MovedBytes)
	}
	wantNodes := map[string]int{"m/0": 1, "m/1": 1, "m/2": 2, "m/3": 2}
	for _, p := range s.Ledger().PagesForProcess("p") {
		key := p.ID.MappingID + "/" + strconv.FormatUint(p.ID.Index, 10)
		if got := wantNodes[key]; got != p.Node {
			t.Fatalf("page %s on node %d, want %d", p.ID.String(), p.Node, got)
		}
	}
	for _, issue := range s.Ledger().Audit(s.Topology()).Issues {
		if issue.Code == "batch-bytes" || issue.Code == "batch-commit" || issue.Code == "batch-cursor" {
			t.Fatalf("audit issue: %+v", issue)
		}
	}
}

// When every current candidate is unusable the remaining pages are explicitly
// blocked with reasons; bringing a node back lets a later replan recover them.
func TestNW04ReplanBlocksWithoutAlternativeAndRecovers(t *testing.T) {
	s := nw04Setup(t, []int{0, 1}, 3)
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ledger().SetAllowedNodes("p", []int{1}); err != nil {
		t.Fatal(err)
	}

	rp, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Kept != 1 || rp.Blocked != 2 || rp.Rerouted != 0 {
		t.Fatalf("replan=%+v", rp)
	}
	if rp.Batch.State != ledger.BatchBlocked || rp.Batch.BlockedBytes != 8192 || rp.Batch.MovedBytes != 4096 {
		t.Fatalf("batch after blocking replan: state=%s blocked=%d moved=%d", rp.Batch.State, rp.Batch.BlockedBytes, rp.Batch.MovedBytes)
	}
	for i := 1; i < 3; i++ {
		m := rp.Batch.Moves[i]
		if m.Status != "blocked" || m.Error == "" {
			t.Fatalf("move %d not explicitly blocked: %+v", i, m)
		}
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 0 || run.Blocked != 0 {
		t.Fatalf("blocked moves must be skipped by run: %+v", run)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.ID.Index >= 1 && p.Node != 0 {
			t.Fatalf("blocked page %s moved to %d", p.ID.String(), p.Node)
		}
	}

	// Node returns: replan reaffirms the original route and execution finishes.
	if err := s.SetNodeOnline(1, true); err != nil {
		t.Fatal(err)
	}
	rp2, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if rp2.Blocked != 0 || rp2.Reaffirmed != 2 || rp2.Batch.State != ledger.BatchPlanned {
		t.Fatalf("recovery replan=%+v", rp2)
	}
	fin, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if fin.Completed != 2 {
		t.Fatalf("recovery run=%+v", fin)
	}
	b, _ := s.Ledger().Batch("b")
	if b.State != ledger.BatchCompleted || b.MovedBytes != 12288 {
		t.Fatalf("final batch=%+v", b)
	}
}

// Pinned pages that carry a pending move are blocked by replan and never moved;
// pinned pages excluded at initial plan time keep their blocked-byte carry.
func TestNW04ReplanNeverMovesPinned(t *testing.T) {
	// Case 1: pin a page after planning; its pending move must become blocked.
	s := nw04Setup(t, []int{0, 1}, 2)
	pages := s.Ledger().PagesForProcess("p")
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Ledger().SetPinned(pages[1].ID, true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	rp, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Blocked != 1 || rp.Rerouted != 1 {
		t.Fatalf("expected one pinned block and one self-reroute: %+v", rp)
	}
	pinnedMove := rp.Batch.Moves[1]
	if pinnedMove.Page != pages[1].ID || pinnedMove.Status != "blocked" || pinnedMove.Error != "page is pinned" {
		t.Fatalf("pinned move not blocked correctly: %+v", pinnedMove)
	}
	run, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if run.Completed != 1 {
		t.Fatalf("run=%+v", run)
	}
	again := s.Ledger().PagesForProcess("p")
	if again[1].Node != 0 || again[1].Pinned != true {
		t.Fatalf("pinned page relocated: %+v", again[1])
	}

	// Case 2: pinned at plan time (no move entry) plus a later blocked move;
	// BlockedBytes must keep both contributions without double counting.
	s2 := nw04Setup(t, []int{0, 1}, 3)
	p2 := s2.Ledger().PagesForProcess("p")
	if err := s2.Ledger().SetPinned(p2[0].ID, true); err != nil {
		t.Fatal(err)
	}
	plan, err := s2.PlanMigration(migration.PlanRequest{BatchID: "c", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Batch.Moves) != 2 || plan.Batch.BlockedBytes != 4096 {
		t.Fatalf("plan with pinned page: moves=%d blocked=%d", len(plan.Batch.Moves), plan.Batch.BlockedBytes)
	}
	if _, err := s2.RunMigration(migration.RunRequest{BatchID: "c", MaxMoves: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s2.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.Ledger().SetAllowedNodes("p", []int{1}); err != nil {
		t.Fatal(err)
	}
	rp2, err := s2.ReplanMigration(migration.ReplanRequest{BatchID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	// 4096 pinned-at-plan carry + 4096 explicitly blocked replacement item.
	if rp2.Batch.BlockedBytes != 8192 {
		t.Fatalf("blocked bytes=%d want 8192", rp2.Batch.BlockedBytes)
	}
	for _, m := range rp2.Batch.Moves {
		if m.Page == p2[0].ID {
			t.Fatal("pinned-at-plan page must not gain a move")
		}
	}
	if got := s2.Ledger().PagesForProcess("p")[0]; got.Node != 0 {
		t.Fatalf("originally pinned page moved to %d", got.Node)
	}
}

// Node removal from the topology (not just offline) is handled at the engine
// level through the topology provider.
func TestNW04ReplanAfterNodeRemoved(t *testing.T) {
	topo := testkit.Topology()
	l := ledger.New()
	b := residency.NewSynthetic()
	tfunc := func() topology.Topology { return topo }
	if err := l.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	placer := placement.New(tfunc, l, b)
	if _, err := placer.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 16384}); err != nil {
		t.Fatal(err)
	}
	eng := migration.New(tfunc, l, b)
	if _, err := eng.Plan(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Run(migration.RunRequest{BatchID: "b", MaxMoves: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.SetAllowedNodes("p", []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	// Remove node 1 and its distance rows, simulating a topology update.
	delete(topo.Nodes, 1)
	delete(topo.Distances, 1)
	for from, row := range topo.Distances {
		delete(row, 1)
		topo.Distances[from] = row
	}
	rp, err := eng.Replan(migration.ReplanRequest{BatchID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if rp.Rerouted != 2 || rp.Blocked != 0 {
		t.Fatalf("replan after removal=%+v", rp)
	}
	for i := 2; i < 4; i++ {
		if rp.Batch.Moves[i].To != 2 {
			t.Fatalf("move %d target=%d want 2 (moves=%+v)", i, rp.Batch.Moves[i].To, rp.Batch.Moves)
		}
	}
	fin, err := eng.Run(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if fin.Completed != 2 {
		t.Fatalf("run=%+v", fin)
	}
	batch, _ := l.Batch("b")
	if batch.State != ledger.BatchCompleted || batch.MovedBytes != 16384 {
		t.Fatalf("batch=%+v", batch)
	}
}

// The JSON router exposes replan_migration with both nested and flat request
// shapes, and update_topology can remove a node before replanning.
func TestNW04RouterReplanAndTopologyUpdate(t *testing.T) {
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	r := service.NewRouter()
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	a := placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 16384}
	if got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &a}); !got.OK {
		t.Fatal(got.Error)
	}
	plan := migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}
	if got := r.Handle(service.Request{ID: "4", Op: "plan_migration", Plan: &plan}); !got.OK {
		t.Fatal(got.Error)
	}
	run := migration.RunRequest{BatchID: "b", MaxMoves: 2}
	if got := r.Handle(service.Request{ID: "5", Op: "run_migration", Run: &run}); !got.OK {
		t.Fatal(got.Error)
	}
	// Replace the topology with a two-node version (node 1 removed).
	reduced := []byte(`{"version":2,"epoch":2,"nodes":[
		{"id":0,"cpus":[0,1],"tier":"dram","online":true,"base_capacity":65536,"huge_capacity":8388608,"base_page_size":4096,"huge_page_size":2097152},
		{"id":2,"cpus":[4,5],"tier":"pmem","online":true,"base_capacity":262144,"huge_capacity":16777216,"base_page_size":4096,"huge_page_size":2097152}],
		"distances":[{"from":0,"to":0,"value":10},{"from":0,"to":2,"value":35},{"from":2,"to":0,"value":36},{"from":2,"to":2,"value":10}]}`)
	if got := r.Handle(service.Request{ID: "6", Op: "update_topology", Topology: reduced}); !got.OK {
		t.Fatal(got.Error)
	}
	replan := migration.ReplanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{2}}
	got := r.Handle(service.Request{ID: "7", Op: "replan_migration", Replan: &replan})
	if !got.OK {
		t.Fatal(got.Error)
	}
	rp, ok := got.Result.(migration.ReplanReceipt)
	if !ok {
		t.Fatalf("result type %T", got.Result)
	}
	if rp.Kept != 2 || rp.Rerouted != 2 {
		t.Fatalf("router replan=%+v", rp)
	}
	runAll := migration.RunRequest{BatchID: "b", RetryFailures: true}
	if got := r.Handle(service.Request{ID: "8", Op: "run_migration", Run: &runAll}); !got.OK {
		t.Fatal(got.Error)
	}
	batch, ok := r.Service().Ledger().Batch("b")
	if !ok || batch.State != ledger.BatchCompleted || batch.MovedBytes != 16384 {
		t.Fatalf("batch after router replan/run: ok=%v batch=%+v", ok, batch)
	}
	// The two completed items stay on removed node 1; verify flags the unknown
	// node but ledger/backend totals still agree. This is the intended
	// "completed receipts are preserved" behavior.
	got = r.Handle(service.Request{ID: "9", Op: "verify", ProcessID: "p"})
	if !got.OK {
		t.Fatal(got.Error)
	}
	report := got.Result.(verify.Report)
	if report.Counts["unknown-node"] != 1 {
		t.Fatalf("expected one unknown-node issue for preserved node-1 pages, report=%+v", report)
	}
	if report.LedgerBytes != report.ObservedBytes || report.LedgerBytes != 16384 {
		t.Fatalf("byte totals drifted: %+v", report)
	}
}

// The plan_migration op gains a replan flag as an alternate entry point.
func TestNW04PlanReplanFlag(t *testing.T) {
	s := nw04Setup(t, []int{0, 1, 2}, 2)
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ledger().SetAllowedNodes("p", []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	receipt, err := s.PlanMigration(migration.PlanRequest{
		BatchID: "b", ProcessID: "p", TargetNodes: []int{2}, IncludeCold: true, Replan: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Batch.ReplanCount != 1 || len(receipt.Batch.Moves) != 2 {
		t.Fatalf("flag replan receipt=%+v", receipt)
	}
	if receipt.Batch.Moves[1].To != 2 || receipt.Batch.Moves[1].Status != "pending" {
		t.Fatalf("remaining move not rerouted: %+v", receipt.Batch.Moves[1])
	}
}

// A replanned batch survives checkpoint/reopen and finishes equivalently.
func TestNW04ReplanCheckpointRoundTrip(t *testing.T) {
	s := nw04Setup(t, []int{0, 1, 2}, 4)
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", MaxMoves: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetNodeOnline(1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ledger().SetAllowedNodes("p", []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReplanMigration(migration.ReplanRequest{BatchID: "b"}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "replan.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	resumed, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resumed.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	rep := resumed.Verify("p")
	if !rep.Healthy {
		t.Fatalf("resumed verify issues=%+v", rep.Issues)
	}
	b, _ := resumed.Ledger().Batch("b")
	if b.State != ledger.BatchCompleted || b.MovedBytes != 16384 || b.ReplanCount != 1 {
		t.Fatalf("resumed batch=%+v", b)
	}
	nodes := map[string]int{}
	for _, p := range resumed.Ledger().PagesForProcess("p") {
		nodes[p.ID.MappingID+"/"+strconv.FormatUint(p.ID.Index, 10)] = p.Node
	}
	if nodes["m/0"] != 1 || nodes["m/1"] != 1 || nodes["m/2"] != 2 || nodes["m/3"] != 2 {
		t.Fatalf("nodes after resume=%v", nodes)
	}
}
