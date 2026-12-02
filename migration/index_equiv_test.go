package migration_test

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/service"
	"numaweft/topology"
)

// legacyPlan is a verbatim copy of the pre-index planner: scan every page,
// stable-sort the whole set, gate by MinimumHotness, adjudicate capacity with
// the same virtual-charge rule. It is the exhaustive reference the incremental
// index must match move for move.
func legacyPlan(t topology.Topology, l *ledger.Store, r migration.PlanRequest) (migration.PlanReceipt, error) {
	if r.BatchID == "" || r.ProcessID == "" {
		return migration.PlanReceipt{}, fmt.Errorf("batch and process ids are required")
	}
	if old, ok := l.Batch(r.BatchID); ok {
		return migration.PlanReceipt{Batch: old}, nil
	}
	p, ok := l.Process(r.ProcessID)
	if !ok {
		return migration.PlanReceipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	targets := r.TargetNodes
	if len(targets) == 0 {
		targets = p.AllowedNodes
	}
	for _, id := range targets {
		n, ok := t.Nodes[id]
		if !ok || !n.Online || !ledger.ContainsInt(p.AllowedNodes, id) {
			return migration.PlanReceipt{}, fmt.Errorf("target node %d is unavailable or disallowed", id)
		}
	}
	pages := l.PagesForProcess(r.ProcessID)
	sort.SliceStable(pages, func(i, j int) bool {
		if pages[i].Hotness != pages[j].Hotness {
			return pages[i].Hotness > pages[j].Hotness
		}
		return pages[i].ID.String() < pages[j].ID.String()
	})
	virtual := map[ledger.ChargeKey]uint64{}
	for _, id := range targets {
		for _, kind := range []topology.PageKind{topology.Base, topology.Huge} {
			u := l.Usage(id, kind)
			virtual[ledger.ChargeKey{Node: id, Kind: kind}] = u.Used + u.Reserved
		}
	}
	receipt := migration.PlanReceipt{}
	b := ledger.MigrationBatch{ID: r.BatchID, ProcessID: r.ProcessID, TopologyEpoch: t.Epoch, PolicyGeneration: p.PolicyGeneration, State: ledger.BatchPlanned}
	for _, page := range pages {
		receipt.Considered++
		if page.Hotness < r.MinimumHotness && !r.IncludeCold {
			continue
		}
		if ledger.ContainsInt(targets, page.Node) {
			receipt.AlreadyPlaced++
			continue
		}
		if page.Pinned {
			receipt.Pinned++
			b.BlockedBytes += page.Bytes
			continue
		}
		to, ok := legacyChooseTarget(t, page, targets, virtual)
		if !ok {
			receipt.NoCapacity++
			continue
		}
		virtual[ledger.ChargeKey{Node: to, Kind: page.Kind}] += page.Bytes
		b.Moves = append(b.Moves, ledger.Move{Page: page.ID, From: page.Node, To: to, Bytes: page.Bytes, Status: "pending"})
		receipt.Bytes += page.Bytes
	}
	if len(b.Moves) == 0 && receipt.Pinned > 0 {
		b.State = ledger.BatchBlocked
	}
	if err := l.PutBatch(b); err != nil {
		return migration.PlanReceipt{}, err
	}
	b, _ = l.Batch(b.ID)
	receipt.Batch = b
	return receipt, nil
}

func legacyChooseTarget(t topology.Topology, p ledger.Page, targets []int, virtual map[ledger.ChargeKey]uint64) (int, bool) {
	best := 0
	bestCost := ^uint64(0)
	for _, id := range targets {
		n := t.Nodes[id]
		used := virtual[ledger.ChargeKey{Node: id, Kind: p.Kind}]
		if used+p.Bytes > n.Capacity[p.Kind] {
			continue
		}
		d, ok := t.Distance(p.Node, id)
		if !ok {
			continue
		}
		pageSize := n.PageSize[p.Kind]
		if pageSize == 0 {
			pageSize = 1
		}
		cost := uint64(d)*1_000_000 + used/pageSize
		if cost < bestCost || (cost == bestCost && id < best) {
			best, bestCost = id, cost
		}
	}
	return best, bestCost != ^uint64(0)
}

func tightTopology() topology.Topology {
	// Nodes 0 and 1 hold only 16 base pages each; node 2 is roomy but far,
	// forcing the planner to fill node 1, overflow to node 2 and eventually
	// report no-capacity verdicts.
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 2, CPUs: []int{2}, Tier: "pmem", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 256 << 10, topology.Huge: 16 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{
		0: {0: 10, 1: 20, 2: 35},
		1: {0: 21, 1: 10, 2: 30},
		2: {0: 36, 1: 31, 2: 10},
	}
	t, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	return t
}

func roomyTopology() topology.Topology {
	// Same distance/tier shape as tightTopology but with enough capacity for
	// the thousands-of-pages sparse workloads.
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 1 << 26, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 1 << 26, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 2, CPUs: []int{2}, Tier: "pmem", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 1 << 27, topology.Huge: 16 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{
		0: {0: 10, 1: 20, 2: 35},
		1: {0: 21, 1: 10, 2: 30},
		2: {0: 36, 1: 31, 2: 10},
	}
	t, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	return t
}

func assertReceiptsEqual(t *testing.T, got, want migration.PlanReceipt, label string) {
	t.Helper()
	if got.Considered != want.Considered || got.AlreadyPlaced != want.AlreadyPlaced ||
		got.Pinned != want.Pinned || got.NoCapacity != want.NoCapacity || got.Bytes != want.Bytes {
		t.Fatalf("%s receipt mismatch: got=%+v want=%+v", label, got, want)
	}
	gb, wb := got.Batch, want.Batch
	if gb.State != wb.State || gb.BlockedBytes != wb.BlockedBytes || len(gb.Moves) != len(wb.Moves) {
		t.Fatalf("%s batch header mismatch: got=%+v want=%+v", label, gb, wb)
	}
	for i := range wb.Moves {
		g, w := gb.Moves[i], wb.Moves[i]
		if g.Page != w.Page || g.From != w.From || g.To != w.To || g.Bytes != w.Bytes || g.Status != w.Status {
			t.Fatalf("%s move %d differs in identity/order/capacity verdict: got=%+v want=%+v", label, i, g, w)
		}
	}
}

// TestPlannerExhaustiveEquivalence runs randomized worlds through both the
// legacy full-scan planner and the index planner. Every move's identity,
// order, target adjudication and every receipt counter must match.
func TestPlannerExhaustiveEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(20261202))
	topo := tightTopology()
	for iteration := 0; iteration < 40; iteration++ {
		svc, err := service.New(topo)
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
			t.Fatal(err)
		}
		pageCount := 8 + rng.Intn(28)
		mappings := 1 + rng.Intn(3)
		allIDs := []ledger.PageID{}
		for m := 0; m < mappings; m++ {
			n := pageCount / mappings
			if m == 0 {
				n += pageCount % mappings
			}
			mappingID := fmt.Sprintf("map%d", m)
			rec, err := svc.Allocate(allocRequest(fmt.Sprintf("req-%d-%d", iteration, m), mappingID, n))
			if err != nil {
				t.Fatalf("iter=%d allocate: %v", iteration, err)
			}
			for _, pg := range rec.Pages {
				allIDs = append(allIDs, pg.ID)
			}
		}
		// Random hotness with deliberate duplicates and cold zeros; pin a few.
		for _, id := range allIDs {
			hot := uint64(rng.Intn(12))
			if rng.Intn(4) == 0 {
				hot = 0
			}
			if err := svc.Ledger().SetHotness(id, hot); err != nil {
				t.Fatal(err)
			}
			if rng.Intn(7) == 0 {
				if err := svc.Ledger().SetPinned(id, true); err != nil {
					t.Fatal(err)
				}
			}
		}

		legacyStore := svc.Ledger().Clone()
		indexStore := svc.Ledger().Clone()
		indexEngine := migration.New(func() topology.Topology { return topo }, indexStore, residency.NewSynthetic())

		targetSets := [][]int{{1, 2}, {1}, {2}, {0, 1, 2}}
		thresholds := []uint64{0, 1, 5, 11, 100}
		for round := 0; round < 6; round++ {
			targets := targetSets[rng.Intn(len(targetSets))]
			minimum := thresholds[rng.Intn(len(thresholds))]
			includeCold := rng.Intn(2) == 0
			req := migration.PlanRequest{
				BatchID:        fmt.Sprintf("batch-%d-%d", iteration, round),
				ProcessID:      "p",
				TargetNodes:    targets,
				MinimumHotness: minimum,
				IncludeCold:    includeCold,
			}
			want, errWant := legacyPlan(topo, legacyStore, req)
			got, errGot := indexEngine.Plan(req)
			if (errWant == nil) != (errGot == nil) || (errWant != nil && errWant.Error() != errGot.Error()) {
				t.Fatalf("iter=%d round=%d error mismatch: got=%v want=%v", iteration, round, errGot, errWant)
			}
			if errWant == nil {
				assertReceiptsEqual(t, got, want, fmt.Sprintf("iter=%d round=%d", iteration, round))
			}
			// Hotness churn between rounds must keep both worlds and both
			// indexes in the same state.
			for _, id := range allIDs {
				if rng.Intn(3) == 0 {
					hot := uint64(rng.Intn(14))
					if err := legacyStore.SetHotness(id, hot); err != nil {
						t.Fatal(err)
					}
					if err := indexStore.SetHotness(id, hot); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
	}
}

func allocRequest(id, mappingID string, pages int) placement.Request {
	return placement.Request{RequestID: id, ProcessID: "p", MappingID: mappingID, Kind: topology.Base, Bytes: uint64(pages) * 4096}
}

// TestPlannerEquivalentAfterReleaseAndReopen exercises the remaining two
// consistency points: freeing pages updates the index immediately, and a
// checkpoint/reopen rebuild yields plans identical to the exhaustive legacy
// reference.
func TestPlannerEquivalentAfterReleaseAndReopen(t *testing.T) {
	topo := roomyTopology()
	svc, err := service.New(topo)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	rec, err := svc.Allocate(allocRequest("r", "m", 20))
	if err != nil {
		t.Fatal(err)
	}
	for i, pg := range rec.Pages {
		if err := svc.Ledger().SetHotness(pg.ID, uint64(20-i)); err != nil {
			t.Fatal(err)
		}
	}
	// Release every fourth page before any batch exists.
	var freed []ledger.PageID
	for i, pg := range rec.Pages {
		if i%4 == 0 {
			freed = append(freed, pg.ID)
		}
	}
	if n, err := svc.Ledger().ReleasePages(freed); err != nil || n != len(freed) {
		t.Fatalf("release n=%d err=%v", n, err)
	}
	if got := svc.Ledger().PageCount("p"); got != 20-len(freed) {
		t.Fatalf("count after release=%d", got)
	}

	legacyStore := svc.Ledger().Clone()
	want, err := legacyPlan(topo, legacyStore, migration.PlanRequest{BatchID: "ref", ProcessID: "p", TargetNodes: []int{1, 2}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "state.json")
	if err := svc.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.PlanMigration(migration.PlanRequest{BatchID: "idx", ProcessID: "p", TargetNodes: []int{1, 2}, IncludeCold: true})
	if err != nil {
		t.Fatal(err)
	}
	assertReceiptsEqual(t, got, want, "reopen")

	// Threshold plan on the rebuilt index must also match, and must skip the
	// cold pages without reviving any freed identity.
	wantHot, err := legacyPlan(topo, legacyStore, migration.PlanRequest{BatchID: "ref-hot", ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 10})
	if err != nil {
		t.Fatal(err)
	}
	gotHot, err := reopened.PlanMigration(migration.PlanRequest{BatchID: "idx-hot", ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 10})
	if err != nil {
		t.Fatal(err)
	}
	assertReceiptsEqual(t, gotHot, wantHot, "reopen-threshold")
	for _, m := range gotHot.Batch.Moves {
		for _, id := range freed {
			if m.Page == id {
				t.Fatalf("released page %s reappeared in plan", id.String())
			}
		}
	}
}

// TestPlannerRunEquivalence confirms identity, order, capacity adjudication
// and execution outcome all match when both planners drive a full run.
func TestPlannerRunEquivalence(t *testing.T) {
	topo := tightTopology()
	svc, err := service.New(topo)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	rec, err := svc.Allocate(allocRequest("r", "m", 24))
	if err != nil {
		t.Fatal(err)
	}
	for i, pg := range rec.Pages {
		_ = svc.Ledger().SetHotness(pg.ID, uint64((i*7)%13))
	}

	// Two independent worlds, each with a backend materializing the same pages.
	legacyStore := svc.Ledger().Clone()
	indexStore := svc.Ledger().Clone()
	legacyBackend := residency.NewSynthetic()
	indexBackend := residency.NewSynthetic()
	obs := make([]residency.Observation, 0, len(rec.Pages))
	for _, pg := range svc.Ledger().AllPages() {
		obs = append(obs, residency.Observation{Page: pg.ID, Node: pg.Node, Kind: pg.Kind, Bytes: pg.Bytes, Generation: pg.ID.Generation})
	}
	if err := legacyBackend.Materialize(obs); err != nil {
		t.Fatal(err)
	}
	if err := indexBackend.Materialize(append([]residency.Observation(nil), obs...)); err != nil {
		t.Fatal(err)
	}
	legacyEngine := migration.New(func() topology.Topology { return topo }, legacyStore, legacyBackend)
	indexEngine := migration.New(func() topology.Topology { return topo }, indexStore, indexBackend)

	req := migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1, 2}, IncludeCold: true}
	want, err := legacyEngine.Plan(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := indexEngine.Plan(req)
	if err != nil {
		t.Fatal(err)
	}
	assertReceiptsEqual(t, got, want, "run-plan")

	wantRun, err := legacyEngine.Run(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	gotRun, err := indexEngine.Run(migration.RunRequest{BatchID: "b", RetryFailures: true})
	if err != nil {
		t.Fatal(err)
	}
	if gotRun.Attempted != wantRun.Attempted || gotRun.Completed != wantRun.Completed ||
		gotRun.Blocked != wantRun.Blocked || gotRun.Retriable != wantRun.Retriable || gotRun.MovedBytes != wantRun.MovedBytes {
		t.Fatalf("run receipt mismatch: got=%+v want=%+v", gotRun, wantRun)
	}
	if gotRun.Batch.State != wantRun.Batch.State {
		t.Fatalf("final state got=%s want=%s", gotRun.Batch.State, wantRun.Batch.State)
	}
	for i := range wantRun.Batch.Moves {
		g, w := gotRun.Batch.Moves[i], wantRun.Batch.Moves[i]
		if g != w {
			t.Fatalf("executed move %d differs: got=%+v want=%+v", i, g, w)
		}
	}
	// Final residency must be page-for-page identical.
	gotPages := indexStore.PagesForProcess("p")
	wantPages := legacyStore.PagesForProcess("p")
	if len(gotPages) != len(wantPages) {
		t.Fatalf("page count %d vs %d", len(gotPages), len(wantPages))
	}
	for i := range wantPages {
		if gotPages[i].ID != wantPages[i].ID || gotPages[i].Node != wantPages[i].Node {
			t.Fatalf("final residency %d: got=%s@%d want=%s@%d", i, gotPages[i].ID.String(), gotPages[i].Node, wantPages[i].ID.String(), wantPages[i].Node)
		}
	}
}

// TestSparseHotSetCutsIndexAccess is the headline workload guarantee: a large
// process with a handful of hot pages must let the planner reach the hot set
// through a logarithmic index walk rather than a full scan.
func TestSparseHotSetCutsIndexAccess(t *testing.T) {
	const total, hot = 2048, 16
	topo := roomyTopology()
	svc, err := service.New(topo)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	// Split across mappings to also cover multi-mapping index entries.
	per := total / 2
	if _, err := svc.Allocate(allocRequest("a", "m0", per)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Allocate(allocRequest("b", "m1", total-per)); err != nil {
		t.Fatal(err)
	}
	all := svc.Ledger().PagesForProcess("p")
	if len(all) != total {
		t.Fatalf("pages=%d", len(all))
	}
	for i, pg := range all {
		h := uint64(0)
		if i < hot {
			h = 500 + uint64(i)
		}
		if err := svc.Ledger().SetHotness(pg.ID, h); err != nil {
			t.Fatal(err)
		}
	}
	entries, visits := svc.Ledger().HotIndexStats("p", 500)
	if entries != hot {
		t.Fatalf("hot entries=%d want %d", entries, hot)
	}
	if visits >= total/4 {
		t.Fatalf("sparse scan visited %d of %d nodes; index is not incremental", visits, total)
	}
	t.Logf("sparse workload: %d pages, %d hot, index visits=%d (legacy scan+sort touched %d)", total, hot, visits, total)

	plan, err := svc.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 500})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Considered != total {
		t.Fatalf("considered=%d want %d", plan.Considered, total)
	}
	if len(plan.Batch.Moves) == 0 {
		t.Fatal("expected moves for the hot set")
	}
	for _, m := range plan.Batch.Moves {
		if pg, ok := svc.Ledger().Page(m.Page); !ok || pg.Hotness < 500 {
			t.Fatalf("cold page %s admitted by threshold plan", m.Page.String())
		}
	}
	// The same plan through the legacy reference must be identical.
	legacyStore := svc.Ledger().Clone()
	want, err := legacyPlan(topo, legacyStore, migration.PlanRequest{BatchID: "ref", ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 500})
	if err != nil {
		t.Fatal(err)
	}
	assertReceiptsEqual(t, plan, want, "sparse")
}

// buildSparseWorld creates a process of total pages where only the first
// hotCount pages clear the 500 hotness threshold.
func buildSparseWorld(t *testing.B, topo topology.Topology, total, hotCount int, tag string) (*service.Service, *ledger.Store) {
	svc, err := service.New(topo)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Allocate(placement.Request{RequestID: "alloc-" + tag, ProcessID: "p", MappingID: "m0", Kind: topology.Base, Bytes: uint64(total) * 4096}); err != nil {
		t.Fatal(err)
	}
	for i, pg := range svc.Ledger().PagesForProcess("p") {
		h := uint64(0)
		if i < hotCount {
			h = 500 + uint64(i)
		}
		_ = svc.Ledger().SetHotness(pg.ID, h)
	}
	store := svc.Ledger().Clone()
	return svc, store
}

// BenchmarkPlanOnlySparse isolates the plan call itself on prebuilt worlds.
// Both worlds hold the same pages; the legacy path full-scans and stable-sorts
// every page while the index path walks only the threshold subtree.
func BenchmarkPlanOnlySparse(b *testing.B) {
	const total, hotCount = 8192, 32
	topo := roomyTopology()
	_, legacyStore := buildSparseWorld(b, topo, total, hotCount, "legacy")
	_, indexStore := buildSparseWorld(b, topo, total, hotCount, "index")
	indexEngine := migration.New(func() topology.Topology { return topo }, indexStore, residency.NewSynthetic())
	req := migration.PlanRequest{ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 500}
	b.Run("legacy", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			req.BatchID = fmt.Sprintf("legacy%d", n)
			if _, err := legacyPlan(topo, legacyStore, req); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("index", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			req.BatchID = fmt.Sprintf("index%d", n)
			if _, err := indexEngine.Plan(req); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkLegacySparsePlan is the pre-index baseline (full scan plus stable
// sort of every page) on the identical sparse world, for a direct comparison
// against BenchmarkSparseHotSetPlan.
func BenchmarkLegacySparsePlan(b *testing.B) {
	const total, hot = 8192, 32
	topo := roomyTopology()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		svc, err := service.New(topo)
		if err != nil {
			b.Fatal(err)
		}
		_ = svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}})
		if _, err := svc.Allocate(allocRequest(fmt.Sprintf("a%d", n), "m0", total)); err != nil {
			b.Fatal(err)
		}
		for i, pg := range svc.Ledger().PagesForProcess("p") {
			h := uint64(0)
			if i < hot {
				h = 500 + uint64(i)
			}
			_ = svc.Ledger().SetHotness(pg.ID, h)
		}
		if _, err := legacyPlan(topo, svc.Ledger(), migration.PlanRequest{BatchID: fmt.Sprintf("b%d", n), ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 500}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSparseHotSetPlan(b *testing.B) {
	const total, hot = 8192, 32
	topo := roomyTopology()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		// A fresh world per iteration mirrors BenchmarkPlanner and keeps
		// capacity identical between iterations; setup is part of the timed
		// path, so the index savings are measured honestly.
		svc, err := service.New(topo)
		if err != nil {
			b.Fatal(err)
		}
		_ = svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}})
		if _, err := svc.Allocate(allocRequest(fmt.Sprintf("a%d", n), "m0", total)); err != nil {
			b.Fatal(err)
		}
		for i, pg := range svc.Ledger().PagesForProcess("p") {
			h := uint64(0)
			if i < hot {
				h = 500 + uint64(i)
			}
			_ = svc.Ledger().SetHotness(pg.ID, h)
		}
		if _, err := svc.PlanMigration(migration.PlanRequest{BatchID: fmt.Sprintf("b%d", n), ProcessID: "p", TargetNodes: []int{1, 2}, MinimumHotness: 500}); err != nil {
			b.Fatal(err)
		}
	}
}
