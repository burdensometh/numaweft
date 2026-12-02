package r11verify

import (
	"path/filepath"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/service"
	"numaweft/swap"
	"numaweft/topology"
)

// fullTwoNodeService builds the exact scenario from the task: two nodes whose
// base-page capacity is exactly filled, with alpha's designated page sitting
// on node 0 although alpha's CPUs are on node 1 and beta's page on node 1
// although beta's CPUs are on node 0. No third node exists, so the exchange
// must use the controller's single staging frame (temp node -1).
func fullTwoNodeService(t *testing.T) (*service.Service, ledger.PageID, ledger.PageID) {
	t.Helper()
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true,
			Capacity: map[topology.PageKind]uint64{topology.Base: 8192, topology.Huge: 8 << 20},
			PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{1}, Tier: "dram", Online: true,
			Capacity: map[topology.PageKind]uint64{topology.Base: 8192, topology.Huge: 8 << 20},
			PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	distances := map[int]map[int]uint32{0: {0: 10, 1: 20}, 1: {0: 21, 1: 10}}
	tp, err := topology.New(nodes, distances)
	if err != nil {
		t.Fatal(err)
	}
	s, err := service.New(tp)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "alpha", CPUs: []int{1}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "beta", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	// Force alpha's two pages onto node 0 and beta's two onto node 1, filling
	// both nodes exactly (2 x 4096 = 8192). Mapping ids are ledger-global.
	ra, err := s.Allocate(placement.Request{RequestID: "alpha-alloc", ProcessID: "alpha", MappingID: "alpha-heap", Kind: topology.Base, Bytes: 8192, PreferredNodes: []int{0}})
	if err != nil {
		t.Fatal(err)
	}
	rb, err := s.Allocate(placement.Request{RequestID: "beta-alloc", ProcessID: "beta", MappingID: "beta-heap", Kind: topology.Base, Bytes: 8192, PreferredNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	a := ra.Pages[0].ID // alpha/heap/0@1, originally on node 0
	b := rb.Pages[0].ID // beta/heap/0@1, originally on node 1
	if p, _ := s.Ledger().Page(a); p.Node != 0 {
		t.Fatalf("setup: page A on node %d", p.Node)
	}
	if p, _ := s.Ledger().Page(b); p.Node != 1 {
		t.Fatalf("setup: page B on node %d", p.Node)
	}
	return s, a, b
}

func swapReq(id string, a, b ledger.PageID) swap.Request {
	return swap.Request{SwapID: id, PageA: swap.PageRef{ID: a}, PageB: swap.PageRef{ID: b}}
}

func obsNode(s *service.Service, pid string, id ledger.PageID) (int, bool) {
	for _, o := range s.Backend().Observe(pid) {
		if o.Page.String() == id.String() {
			return o.Node, true
		}
	}
	return 0, false
}

func assertFinalExchange(t *testing.T, s *service.Service, a, b ledger.PageID) {
	t.Helper()
	pa, ok := s.Ledger().Page(a)
	if !ok {
		t.Fatal("page A missing from ledger")
	}
	pb, ok := s.Ledger().Page(b)
	if !ok {
		t.Fatal("page B missing from ledger")
	}
	if pa.Node != 1 {
		t.Errorf("page A (alpha, CPU node 1) ended on node %d, want 1", pa.Node)
	}
	if pb.Node != 0 {
		t.Errorf("page B (beta, CPU node 0) ended on node %d, want 0", pb.Node)
	}
	// Charges stay tied to the original owning pages and equal their bytes.
	if pa.Charge != pa.Bytes || pb.Charge != pb.Bytes {
		t.Errorf("charge drift: A charge=%d bytes=%d; B charge=%d bytes=%d", pa.Charge, pa.Bytes, pb.Charge, pb.Bytes)
	}
	if node, ok := obsNode(s, "alpha", a); !ok || node != 1 {
		t.Errorf("backend page A node=%d ok=%v, want 1", node, ok)
	}
	if node, ok := obsNode(s, "beta", b); !ok || node != 0 {
		t.Errorf("backend page B node=%d ok=%v, want 0", node, ok)
	}
	for _, pid := range []string{"alpha", "beta"} {
		if r := s.Verify(pid); !r.Healthy {
			t.Errorf("verify(%s) unhealthy after swap: %+v", pid, r.Issues)
		}
	}
	if r := s.Verify(""); !r.Healthy {
		t.Errorf("verify(all) unhealthy after swap: %+v", r.Issues)
	}
	// Billing totals per process are unchanged and now reflect the new nodes.
	rows := map[string]ledger.BillingRow{}
	for _, row := range s.Ledger().Billing() {
		rows[row.ProcessID] = row
	}
	if rows["alpha"].Total != 8192 || rows["beta"].Total != 8192 {
		t.Errorf("billing totals changed: alpha=%d beta=%d", rows["alpha"].Total, rows["beta"].Total)
	}
	if got := rows["alpha"].ByNode[1][topology.Base]; got != 4096 {
		t.Errorf("alpha billing on node1 = %d, want 4096 (swapped page only)", got)
	}
	if got := rows["beta"].ByNode[0][topology.Base]; got != 4096 {
		t.Errorf("beta billing on node0 = %d, want 4096 (swapped page only)", got)
	}
}

func TestSwapPagesFullNodesCompletes(t *testing.T) {
	s, a, b := fullTwoNodeService(t)
	rec, err := s.SwapPages(swapReq("swap-1", a, b))
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Committed || rec.State != ledger.SwapCommitted || rec.Noop {
		t.Fatalf("receipt=%+v", rec)
	}
	if rec.TempNode != ledger.SwapTempStagingNode {
		t.Errorf("temp node=%d, want staging sentinel %d", rec.TempNode, ledger.SwapTempStagingNode)
	}
	if rec.Bytes != 4096 || rec.ProcessA != "alpha" || rec.ProcessB != "beta" {
		t.Errorf("receipt identity fields wrong: %+v", rec)
	}
	if rec.Locality == nil {
		t.Fatal("missing locality receipt")
	} else {
		if rec.Locality.A.BeforeDistance != 21 || rec.Locality.A.AfterDistance != 10 {
			t.Errorf("alpha locality before/after=%d/%d want 21/10", rec.Locality.A.BeforeDistance, rec.Locality.A.AfterDistance)
		}
		if rec.Locality.B.BeforeDistance != 20 || rec.Locality.B.AfterDistance != 10 {
			t.Errorf("beta locality before/after=%d/%d want 20/10", rec.Locality.B.BeforeDistance, rec.Locality.B.AfterDistance)
		}
	}
	assertFinalExchange(t, s, a, b)
}

func TestSwapRetryAfterCompletionIsIdempotent(t *testing.T) {
	s, a, b := fullTwoNodeService(t)
	req := swapReq("swap-idem", a, b)
	if _, err := s.SwapPages(req); err != nil {
		t.Fatal(err)
	}
	movesBefore := s.Backend().Snapshot().MoveCount
	// Repeating the same request (the retry/restart path within one process)
	// must report the completed swap and perform zero backend moves.
	rec, err := s.SwapPages(req)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Committed || !rec.Replayed {
		t.Fatalf("repeat receipt should be committed+replayed: %+v", rec)
	}
	if movesAfter := s.Backend().Snapshot().MoveCount; movesAfter != movesBefore {
		t.Errorf("idempotent retry executed %d new backend moves", movesAfter-movesBefore)
	}
	run, err := s.RunSwap(swap.RunRequest{SwapID: "swap-idem"})
	if err != nil || !run.Committed || !run.Replayed {
		t.Fatalf("RunSwap replay: rec=%+v err=%v", run, err)
	}
	assertFinalExchange(t, s, a, b)
	// Reusing the same swap id for a different pair (alpha's second page) is a
	// conflict, not a second exchange of the original pair.
	alphaPages := s.Ledger().PagesForProcess("alpha")
	if len(alphaPages) != 2 {
		t.Fatalf("expected 2 alpha pages, got %d", len(alphaPages))
	}
	otherA := alphaPages[1].ID
	if otherA.String() == a.String() {
		otherA = alphaPages[0].ID
	}
	if _, err := s.SwapPages(swapReq("swap-idem", otherA, b)); err == nil {
		t.Fatal("expected conflict when reusing swap id with a different request")
	}
}

func TestSwapFailureAtEachStepThenRetry(t *testing.T) {
	for _, ordinal := range []int{1, 2, 3} {
		name := map[int]string{1: "first-step", 2: "middle-step", 3: "last-step"}[ordinal]
		t.Run(name, func(t *testing.T) {
			s, a, b := fullTwoNodeService(t)
			s.Backend().InjectMoveFailure(ordinal, "injected swap failure")
			req := swapReq("swap-fail", a, b)

			rec, err := s.SwapPages(req)
			if err != nil {
				t.Fatalf("step failure must be a receipt, not a Go error: %v", err)
			}
			if rec.Committed || rec.Retriable != 1 {
				t.Fatalf("partial receipt=%+v", rec)
			}
			wantState := map[int]ledger.SwapState{1: ledger.SwapPlanned, 2: ledger.SwapStaging, 3: ledger.SwapCrossed}[ordinal]
			if rec.State != wantState {
				t.Errorf("state after failure at step %d = %s, want %s", ordinal, rec.State, wantState)
			}
			// The confirmation boundary: ledger residency and charges still
			// describe the original pages after the failed attempt.
			pa, _ := s.Ledger().Page(a)
			pb, _ := s.Ledger().Page(b)
			if pa.Node != 0 || pb.Node != 1 {
				t.Errorf("ledger flipped before commit: A node=%d B node=%d", pa.Node, pb.Node)
			}
			if pa.Charge != 4096 || pb.Charge != 4096 {
				t.Errorf("charges changed before commit: %d %d", pa.Charge, pb.Charge)
			}
			sw, ok := s.SwapStatus("swap-fail")
			if !ok {
				t.Fatal("swap record missing")
			}
			errored := 0
			frontier := -1
			for i, st := range sw.Steps {
				if st.Error != "" {
					errored++
					if frontier == -1 {
						frontier = i
					}
				}
				if !st.Done && frontier == -1 {
					frontier = i
				}
			}
			if errored != 1 {
				t.Errorf("expected exactly one errored step, got %d", errored)
			}
			if frontier < 0 || sw.Steps[frontier].Done || sw.Steps[frontier].Error == "" {
				t.Errorf("failed frontier step not recorded: frontier=%d steps=%+v", frontier, sw.Steps)
			}
			for i := 0; i < frontier; i++ {
				if !sw.Steps[i].Done {
					t.Errorf("step %d before the failed frontier must be done", i)
				}
			}

			// Retry the same original swap: it must resume and complete, and
			// must not run the exchange in reverse.
			retry, err := s.SwapPages(req)
			if err != nil {
				t.Fatalf("retry failed: %v", err)
			}
			if !retry.Committed {
				t.Fatalf("retry did not commit: %+v", retry)
			}
			assertFinalExchange(t, s, a, b)

			// A further retry confirms completion without new moves.
			before := s.Backend().Snapshot().MoveCount
			again, err := s.SwapPages(req)
			if err != nil {
				t.Fatal(err)
			}
			if !again.Replayed || s.Backend().Snapshot().MoveCount != before {
				t.Fatalf("post-completion retry not idempotent: replayed=%v moves=%d->%d", again.Replayed, before, s.Backend().Snapshot().MoveCount)
			}
		})
	}
}

func TestSwapCheckpointReopenRecovers(t *testing.T) {
	s, a, b := fullTwoNodeService(t)
	s.Backend().InjectMoveFailure(2, "fail middle step")
	req := swapReq("swap-reopen", a, b)
	rec, err := s.SwapPages(req)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Committed || rec.State != ledger.SwapStaging {
		t.Fatalf("partial rec=%+v", rec)
	}
	path := filepath.Join(t.TempDir(), "swap-checkpoint.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	resumed, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	sw, ok := resumed.SwapStatus("swap-reopen")
	if !ok || sw.State != ledger.SwapStaging || !sw.Steps[0].Done {
		t.Fatalf("swap not restored correctly: %+v ok=%v", sw, ok)
	}
	// The backend snapshot carries the first step's receipt and the page in
	// the staging frame.
	if node, ok := obsNode(resumed, "alpha", a); !ok || node != ledger.SwapTempStagingNode {
		t.Fatalf("alpha page A restored node=%d ok=%v, want temp %d", node, ok, ledger.SwapTempStagingNode)
	}
	retry, err := resumed.SwapPages(req)
	if err != nil {
		t.Fatalf("resume after reopen failed: %v", err)
	}
	if !retry.Committed {
		t.Fatalf("resumed swap not committed: %+v", retry)
	}
	assertFinalExchange(t, resumed, a, b)

	// Checkpoint the completed state, reopen again and retry: the original
	// swap must be recognized as complete and the pair must not swap back.
	finalPath := filepath.Join(t.TempDir(), "swap-final.json")
	if err := resumed.Checkpoint(finalPath); err != nil {
		t.Fatal(err)
	}
	resumed2, err := service.Reopen(finalPath)
	if err != nil {
		t.Fatal(err)
	}
	again, err := resumed2.SwapPages(req)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Committed || !again.Replayed {
		t.Fatalf("post-reopen replay=%+v", again)
	}
	pa, _ := resumed2.Ledger().Page(a)
	pb, _ := resumed2.Ledger().Page(b)
	if pa.Node != 1 || pb.Node != 0 {
		t.Fatalf("after reopen replay pair swapped back: A=%d B=%d", pa.Node, pb.Node)
	}
}

func TestSwapRecoversLandedButUncommitted(t *testing.T) {
	s, a, b := fullTwoNodeService(t)
	req := swapReq("swap-landed", a, b)
	plan, err := s.PlanSwap(req)
	if err != nil {
		t.Fatal(err)
	}
	sw := plan.Swap
	// Simulate the crash window in which all three physical moves were applied
	// and recorded step-by-step but the atomic ledger commit never ran.
	for i, st := range sw.Steps {
		if _, err := s.Backend().Move(residency.MoveRequest{
			OperationID: st.OperationID, Page: st.Page, From: st.From, To: st.To, Bytes: st.Bytes,
		}); err != nil {
			t.Fatalf("step %d backend move: %v", i, err)
		}
		if _, err := s.Ledger().RecordSwapStep(sw.ID, i, uint64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	if before, _ := s.Ledger().Page(a); before.Node != 0 {
		t.Fatalf("ledger must still show original node before commit, got %d", before.Node)
	}
	run, err := s.RunSwap(swap.RunRequest{SwapID: "swap-landed"})
	if err != nil {
		t.Fatal(err)
	}
	if !run.Committed || run.State != ledger.SwapCommitted {
		t.Fatalf("run=%+v", run)
	}
	assertFinalExchange(t, s, a, b)
}

func TestSwapUsesRealTempNodeWhenAvailable(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p1", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "p2", CPUs: []int{2}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	r1, err := s.Allocate(placement.Request{RequestID: "r1", ProcessID: "p1", MappingID: "m1", Kind: topology.Base, Bytes: 4096, PreferredNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.Allocate(placement.Request{RequestID: "r2", ProcessID: "p2", MappingID: "m2", Kind: topology.Base, Bytes: 4096, PreferredNodes: []int{0}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := r1.Pages[0].ID, r2.Pages[0].ID
	if p, _ := s.Ledger().Page(a); p.Node != 1 {
		t.Fatalf("setup A node=%d", p.Node)
	}
	if p, _ := s.Ledger().Page(b); p.Node != 0 {
		t.Fatalf("setup B node=%d", p.Node)
	}
	rec, err := s.SwapPages(swapReq("swap-temp3", a, b))
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Committed || rec.TempNode != 2 {
		t.Fatalf("rec=%+v", rec)
	}
	pa, _ := s.Ledger().Page(a)
	pb, _ := s.Ledger().Page(b)
	if pa.Node != 0 || pb.Node != 1 {
		t.Fatalf("exchange nodes A=%d B=%d want 0/1", pa.Node, pb.Node)
	}
	// No swapped page remains on the temp node after confirmation.
	for _, o := range s.Backend().Observe("") {
		if o.Node == 2 && (o.Page.ProcessID == "p1" || o.Page.ProcessID == "p2") {
			t.Fatalf("page %s stranded on temp node 2", o.Page.String())
		}
	}
	if r := s.Verify(""); !r.Healthy {
		t.Fatalf("verify unhealthy: %+v", r.Issues)
	}
}

func TestSwapRejectsInvalidPairs(t *testing.T) {
	t.Run("pinned page", func(t *testing.T) {
		s, a, b := fullTwoNodeService(t)
		if err := s.Ledger().SetPinned(a, true); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SwapPages(swapReq("bad-pin", a, b)); err == nil {
			t.Fatal("expected pinned-page rejection")
		}
		if _, ok := s.SwapStatus("bad-pin"); ok {
			t.Fatal("rejected swap was persisted")
		}
	})
	t.Run("different shapes", func(t *testing.T) {
		s := testkit.Service()
		_ = s.RegisterProcess(ledger.Process{ID: "p1", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}})
		_ = s.RegisterProcess(ledger.Process{ID: "p2", CPUs: []int{2}, AllowedNodes: []int{0, 1, 2}})
		ra, err := s.Allocate(placement.Request{RequestID: "ra", ProcessID: "p1", MappingID: "base", Kind: topology.Base, Bytes: 4096, PreferredNodes: []int{0}})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := s.Allocate(placement.Request{RequestID: "rb", ProcessID: "p2", MappingID: "huge", Kind: topology.Huge, Bytes: 2 << 20, PreferredNodes: []int{1}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.SwapPages(swapReq("bad-shape", ra.Pages[0].ID, rb.Pages[0].ID)); err == nil {
			t.Fatal("expected shape mismatch rejection")
		}
	})
	t.Run("destination not allowed", func(t *testing.T) {
		s, a, b := fullTwoNodeService(t)
		// Narrow alpha's policy to its current node 0: after the swap A would
		// need node 1, which alpha no longer allows.
		if _, err := s.Ledger().SetAllowedNodes("alpha", []int{0}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SwapPages(swapReq("bad-allow", a, b)); err == nil {
			t.Fatal("expected policy rejection")
		}
	})
	t.Run("unknown swap run", func(t *testing.T) {
		s, _, _ := fullTwoNodeService(t)
		if _, err := s.RunSwap(swap.RunRequest{SwapID: "nope"}); err == nil {
			t.Fatal("expected unknown swap error")
		}
	})
	t.Run("explicit temp on endpoint rejected", func(t *testing.T) {
		s, a, b := fullTwoNodeService(t)
		node := 0
		req := swapReq("bad-temp", a, b)
		req.TempNode = &node
		if _, err := s.SwapPages(req); err == nil {
			t.Fatal("expected endpoint temp rejection")
		}
	})
}

func TestSwapAuditInvariants(t *testing.T) {
	// After a completed swap the ledger audit must report no swap issues and
	// the capacity/usage totals must remain within topology limits.
	s, a, b := fullTwoNodeService(t)
	if _, err := s.SwapPages(swapReq("audit-done", a, b)); err != nil {
		t.Fatal(err)
	}
	audit := s.Ledger().Audit(s.Topology())
	for _, iss := range audit.Issues {
		if len(iss.Code) >= 5 && iss.Code[:5] == "swap-" {
			t.Errorf("unexpected swap audit issue: %+v", iss)
		}
	}
	// After a failed mid-flight swap the ledger still matches the original
	// pair, so audit must not report a partial commit, but must list the swap
	// as incomplete for recovery tooling.
	s2, a2, b2 := fullTwoNodeService(t)
	s2.Backend().InjectMoveFailure(2, "audit failure")
	if _, err := s2.SwapPages(swapReq("audit-partial", a2, b2)); err != nil {
		t.Fatal(err)
	}
	audit2 := s2.Ledger().Audit(s2.Topology())
	for _, iss := range audit2.Issues {
		if iss.Code == "swap-partial-commit" {
			t.Errorf("non-committed swap must not show a flipped ledger: %+v", iss)
		}
	}
	found := false
	for _, id := range audit2.IncompleteBatches {
		if id == "swap:audit-partial" {
			found = true
		}
	}
	if !found {
		t.Errorf("partial swap not listed incomplete: %v", audit2.IncompleteBatches)
	}
}

func TestSwapRollbackRestoresOriginal(t *testing.T) {
	s, a, b := fullTwoNodeService(t)
	s.Backend().InjectMoveFailure(2, "fail before rollback")
	req := swapReq("swap-rb", a, b)
	if rec, err := s.SwapPages(req); err != nil || rec.Committed {
		t.Fatalf("expected partial: rec=%+v err=%v", rec, err)
	}
	rb, err := s.RollbackSwap("swap-rb")
	if err != nil {
		t.Fatal(err)
	}
	if rb.State != ledger.SwapAborted {
		t.Fatalf("rollback state=%s", rb.State)
	}
	// Compensation restores the physical arrangement: A back on node 0 and B
	// on node 1.
	if node, ok := obsNode(s, "alpha", a); !ok || node != 0 {
		t.Errorf("after rollback page A node=%d ok=%v want 0", node, ok)
	}
	if node, ok := obsNode(s, "beta", b); !ok || node != 1 {
		t.Errorf("after rollback page B node=%d ok=%v want 1", node, ok)
	}
	pa, _ := s.Ledger().Page(a)
	pb, _ := s.Ledger().Page(b)
	if pa.Node != 0 || pb.Node != 1 {
		t.Errorf("ledger changed during rollback: A=%d B=%d", pa.Node, pb.Node)
	}
	if _, err := s.RunSwap(swap.RunRequest{SwapID: "swap-rb"}); err == nil {
		t.Fatal("run on aborted swap must error")
	}
	// Rollback of a committed swap is refused.
	s2, a2, b2 := fullTwoNodeService(t)
	if _, err := s2.SwapPages(swapReq("swap-done", a2, b2)); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.RollbackSwap("swap-done"); err == nil {
		t.Fatal("expected rollback of committed swap to fail")
	}
}
