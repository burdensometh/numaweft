package rebind_test

import (
	"fmt"
	"path/filepath"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/rebind"
	"numaweft/residency"
	"numaweft/service"
	"numaweft/topology"
)

func allocatePages(t *testing.T, s *service.Service, processID, mappingID string, pages int, nodes []int) []ledger.Page {
	t.Helper()
	if err := s.RegisterProcess(ledger.Process{ID: processID, CPUs: []int{nodes[0]}, AllowedNodes: nodes}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "alloc-" + processID, ProcessID: processID, MappingID: mappingID, Kind: topology.Base, Bytes: uint64(pages) * 4096})
	if err != nil {
		t.Fatal(err)
	}
	return r.Pages
}

func TestPreviewClassifiesAllBytes(t *testing.T) {
	s := testkit.Service()
	pages := allocatePages(t, s, "p", "m", 4, []int{0, 1})
	if err := s.Ledger().SetPinned(pages[0].ID, true); err != nil {
		t.Fatal(err)
	}
	before, _ := s.Ledger().Process("p")

	begin, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}, Reason: "tighten"})
	if err != nil {
		t.Fatal(err)
	}
	if begin.Replayed {
		t.Fatal("first begin must not be a replay")
	}
	if begin.Considered != 4 || begin.AlreadyPlaced != 0 {
		t.Fatalf("considered=%d placed=%d", begin.Considered, begin.AlreadyPlaced)
	}
	if begin.MovableBytes != 3*4096 || len(begin.MovablePages) != 3 {
		t.Fatalf("movable=%+v", begin)
	}
	if begin.PinnedBytes != 4096 || len(begin.PinnedPages) != 1 {
		t.Fatalf("pinned=%+v", begin)
	}
	if begin.NoCapacityBytes != 0 || !begin.Ready {
		t.Fatalf("capacity/ready=%+v", begin)
	}
	// The policy must remain fully interpretable under the old generation.
	after, _ := s.Ledger().Process("p")
	if after.PolicyGeneration != before.PolicyGeneration || len(after.AllowedNodes) != 2 {
		t.Fatalf("policy changed during preview: %+v", after)
	}
	if begin.Transaction.State != ledger.RebindOpen || begin.Transaction.PolicyGeneration != before.PolicyGeneration {
		t.Fatalf("transaction snapshot=%+v", begin.Transaction)
	}
}

func TestCommitPublishesGenerationOnlyAfterAllMoves(t *testing.T) {
	s := testkit.Service()
	pages := allocatePages(t, s, "p", "m", 4, []int{0, 1})
	if err := s.Ledger().SetPinned(pages[0].ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	movesBefore := s.Backend().Snapshot().MoveCount

	commit, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if commit.Completed != 3 || commit.MovedBytes != 3*4096 {
		t.Fatalf("commit=%+v", commit)
	}
	if commit.PublishedPolicy != 2 || commit.Process.PolicyGeneration != 2 {
		t.Fatalf("generation not published once: %+v", commit)
	}
	if commit.Process.State != ledger.ProcessDegraded || commit.Process.StrandedBytes != 4096 {
		t.Fatalf("pinned exception not retained: %+v", commit.Process)
	}
	if len(commit.PinnedExceptions) != 1 || commit.PinnedExceptions[0].Reason != ledger.RebindReasonPinned {
		t.Fatalf("exceptions=%+v", commit.PinnedExceptions)
	}
	if commit.Transaction.State != ledger.RebindCommitted {
		t.Fatalf("state=%s", commit.Transaction.State)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Pinned {
			if p.Node != 0 {
				t.Fatalf("pinned page moved to %d", p.Node)
			}
			continue
		}
		if p.Node != 1 {
			t.Fatalf("movable page left on %d", p.Node)
		}
	}
	if report := s.Verify("p"); !report.Healthy {
		t.Fatalf("verify unhealthy after commit: %+v", report.Issues)
	}
	// Repeated commit must not move any page a second time.
	replay, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.MovedBytes != 3*4096 {
		t.Fatalf("replay=%+v", replay)
	}
	if got := s.Backend().Snapshot().MoveCount; got != movesBefore+3 {
		t.Fatalf("backend move count=%d want %d", got, movesBefore+3)
	}
	if p, _ := s.Ledger().Process("p"); p.PolicyGeneration != 2 {
		t.Fatalf("policy generation changed on replay: %d", p.PolicyGeneration)
	}
}

func TestNoCapacityPreviewRejectsCommit(t *testing.T) {
	s := testkit.Service()
	// A second process fills node 1 completely (64KiB base capacity).
	allocatePages(t, s, "filler", "fm", 16, []int{1})
	allocatePages(t, s, "p", "m", 4, []int{0, 1})

	begin, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	if begin.NoCapacityBytes != 4*4096 || len(begin.NoCapacityPages) != 4 || begin.Ready {
		t.Fatalf("preview=%+v", begin)
	}
	if begin.MovableBytes != 0 {
		t.Fatalf("unexpected movable bytes: %d", begin.MovableBytes)
	}
	if _, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"}); err == nil {
		t.Fatal("commit with no-capacity bytes must fail")
	}
	p, _ := s.Ledger().Process("p")
	if p.PolicyGeneration != 1 {
		t.Fatalf("policy generation advanced after failed commit: %d", p.PolicyGeneration)
	}
	txn, _ := s.RebindTransaction("tx1")
	if txn.State != ledger.RebindOpen {
		t.Fatalf("transaction should stay open, got %s", txn.State)
	}
	// Policy edits stay blocked until the transaction is resolved.
	if _, err := s.Ledger().SetAllowedNodes("p", []int{0}); err == nil {
		t.Fatal("SetAllowedNodes must be blocked by an open transaction")
	}
	cancel, err := s.CancelRebind("tx1")
	if err != nil {
		t.Fatal(err)
	}
	if cancel.Transaction.State != ledger.RebindCancelled {
		t.Fatalf("cancel state=%s", cancel.Transaction.State)
	}
	if _, err := s.Ledger().SetAllowedNodes("p", []int{0}); err != nil {
		t.Fatalf("policy edit should work after cancel: %v", err)
	}
}

func TestCommitFailureIsRetriableWithoutDoubleMoves(t *testing.T) {
	s := testkit.Service()
	allocatePages(t, s, "p", "m", 4, []int{0, 1})
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	s.Backend().InjectMoveFailure(2, "transient")

	if _, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"}); err == nil {
		t.Fatal("injected failure must surface")
	}
	p, _ := s.Ledger().Process("p")
	if p.PolicyGeneration != 1 {
		t.Fatalf("policy published despite failed commit: gen=%d", p.PolicyGeneration)
	}
	txn, _ := s.RebindTransaction("tx1")
	if txn.State != ledger.RebindOpen || txn.MovedBytes != 4096 {
		t.Fatalf("txn after failure=%+v", txn)
	}
	movesAfterFailure := s.Backend().Snapshot().MoveCount

	commit, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if commit.Completed != 4 || commit.MovedBytes != 4*4096 || commit.PublishedPolicy != 2 {
		t.Fatalf("retried commit=%+v", commit)
	}
	// The failed move never produced a backend receipt, so its page genuinely
	// needs one move; every successful move is never repeated.
	if got := s.Backend().Snapshot().MoveCount; got != movesAfterFailure+3 {
		t.Fatalf("backend move count=%d, want %d", got, movesAfterFailure+3)
	}
	for _, pg := range s.Ledger().PagesForProcess("p") {
		if pg.Node != 1 {
			t.Fatalf("page %s still on %d", pg.ID, pg.Node)
		}
	}
}

func TestCancelIsIdempotentAndGuardsTerminalStates(t *testing.T) {
	s := testkit.Service()
	allocatePages(t, s, "p", "m", 2, []int{0, 1})
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	first, err := s.CancelRebind("tx1")
	if err != nil {
		t.Fatal(err)
	}
	if first.Replayed {
		t.Fatal("first cancel is not a replay")
	}
	again, err := s.CancelRebind("tx1")
	if err != nil {
		t.Fatal(err)
	}
	if !again.Replayed || again.Transaction.State != ledger.RebindCancelled {
		t.Fatalf("repeated cancel=%+v", again)
	}
	if _, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"}); err == nil {
		t.Fatal("commit after cancel must fail")
	}
	// A cancelled transaction id cannot be re-planned.
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err == nil {
		t.Fatal("reusing a cancelled id must fail")
	}
	// A fresh transaction can start once the old one is terminal.
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx2", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelRebind("tx2"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelRebind("missing"); err == nil {
		t.Fatal("cancelling an unknown id must fail")
	}
}

func TestBeginReplayStablesPreviewAndBlocksConcurrentOpen(t *testing.T) {
	s := testkit.Service()
	allocatePages(t, s, "p", "m", 3, []int{0, 1})
	first, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	if !again.Replayed || again.MovableBytes != first.MovableBytes || again.Transaction.ID != "tx1" {
		t.Fatalf("replayed preview=%+v", again)
	}
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx2", ProcessID: "p", TargetNodes: []int{1}}); err == nil {
		t.Fatal("a second open transaction for the same process must be refused")
	}
}

func TestCommitRejectsPageThatChangedAfterPreview(t *testing.T) {
	s := testkit.Service()
	pages := allocatePages(t, s, "p", "m", 3, []int{0, 1})
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Ledger().SetPinned(pages[1].ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"}); err == nil {
		t.Fatal("commit must reject a page pinned after preview")
	}
	p, _ := s.Ledger().Process("p")
	if p.PolicyGeneration != 1 {
		t.Fatalf("policy changed on rejected commit: gen=%d", p.PolicyGeneration)
	}
	txn, _ := s.RebindTransaction("tx1")
	if txn.State != ledger.RebindOpen {
		t.Fatalf("transaction should remain open: %s", txn.State)
	}
	if _, err := s.CancelRebind("tx1"); err != nil {
		t.Fatal(err)
	}
}

func TestRebindSurvivesReopen(t *testing.T) {
	// Open, partially failed transaction resumes after checkpoint/reopen.
	s := testkit.Service()
	allocatePages(t, s, "p", "m", 4, []int{0, 1})
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	s.Backend().InjectMoveFailure(2, "transient")
	if _, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"}); err == nil {
		t.Fatal("expected injected failure")
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	resumed, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	txn, ok := resumed.RebindTransaction("tx1")
	if !ok || txn.State != ledger.RebindOpen {
		t.Fatalf("transaction not restored: %+v ok=%v", txn, ok)
	}
	commit, err := resumed.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if commit.MovedBytes != 4*4096 || commit.PublishedPolicy != 2 {
		t.Fatalf("resumed commit=%+v", commit)
	}
	if report := resumed.Verify("p"); !report.Healthy {
		t.Fatalf("verify after reopen: %+v", report.Issues)
	}
	// A committed transaction reopened from disk still replays without moves.
	path2 := filepath.Join(t.TempDir(), "state2.json")
	if err := resumed.Checkpoint(path2); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Reopen(path2)
	if err != nil {
		t.Fatal(err)
	}
	movesBefore := reopened.Backend().Snapshot().MoveCount
	replay, err := reopened.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed || replay.PublishedPolicy != 2 {
		t.Fatalf("reopen replay=%+v", replay)
	}
	if got := reopened.Backend().Snapshot().MoveCount; got != movesBefore {
		t.Fatalf("reopen replay moved pages again: count=%d", got)
	}
}

func TestCommitRecoversFromPublishCrash(t *testing.T) {
	s := testkit.Service()
	allocatePages(t, s, "p", "m", 3, []int{0, 1})
	if _, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash between policy publication and the committed-state
	// write: every page is already on its target and the policy generation was
	// published, while the transaction record still says open.
	txn, _ := s.Ledger().Rebind("tx1")
	for i, mv := range txn.Moves {
		if _, err := s.Backend().Move(residency.MoveRequest{OperationID: fmt.Sprintf("rebind/txn-1/%d/%s", i, mv.Page.String()), Page: mv.Page, From: mv.From, To: mv.To, Bytes: mv.Bytes}); err != nil {
			t.Fatal(err)
		}
		if err := s.Ledger().CommitRebindMove("tx1", i, mv.Page, mv.To); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.Ledger().PublishRebindPolicy("tx1"); err != nil {
		t.Fatal(err)
	}
	txn, _ = s.Ledger().Rebind("tx1")
	if txn.State != ledger.RebindOpen {
		t.Fatalf("precondition: txn should still be open, got %s", txn.State)
	}

	commit, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if !commit.Replayed || commit.Transaction.State != ledger.RebindCommitted || commit.PublishedPolicy != 2 {
		t.Fatalf("recovery commit=%+v", commit)
	}
	// Replaying the receipt operation ids returns stored receipts, so no move runs twice.
	if got := s.Backend().Snapshot().MoveCount; got != 3 {
		t.Fatalf("recovery must not re-move pages, count=%d", got)
	}
}

func TestCommitWithoutMovesPublishesPolicy(t *testing.T) {
	s := testkit.Service()
	// Pages already live on node 1: preview has only already-placed bytes.
	allocatePages(t, s, "p", "m", 2, []int{1})
	begin, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	if begin.AlreadyPlaced != 2 || begin.MovableBytes != 0 || !begin.Ready {
		t.Fatalf("preview=%+v", begin)
	}
	commit, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	// Target equals current policy: no generation is burned.
	if commit.Process.PolicyGeneration != 1 || commit.PublishedPolicy != 1 {
		t.Fatalf("commit=%+v", commit)
	}
	if commit.Transaction.State != ledger.RebindCommitted {
		t.Fatalf("state=%s", commit.Transaction.State)
	}
}
