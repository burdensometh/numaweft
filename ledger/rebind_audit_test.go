package ledger_test

import (
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
)

func TestAuditTracksRebindTransactions(t *testing.T) {
	s := testkit.Service().Ledger()
	if err := s.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	txn := ledger.RebindTransaction{
		ID: "tx1", ProcessID: "p", TargetNodes: []int{1}, State: ledger.RebindOpen,
		PolicyGeneration: 1,
		Moves: []ledger.RebindMove{
			{Page: ledger.PageID{ProcessID: "p", MappingID: "m", Index: 0, Generation: 1}, From: 0, To: 1, Bytes: 4096, Status: "pending"},
		},
		MovableBytes: 4096,
	}
	if err := s.PutRebindTransaction(txn); err != nil {
		t.Fatal(err)
	}
	audit := s.Audit(testkit.Topology())
	found := false
	for _, id := range audit.OpenRebinds {
		if id == "tx1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("open rebind not listed: %+v", audit.OpenRebinds)
	}
	if !hasIssue(audit.Issues, "rebind-page") {
		t.Fatalf("expected rebind-page issue, got %+v", audit.Issues)
	}

	// Tampering the byte counters surfaces the dedicated invariant issue.
	bad, _ := s.Rebind("tx1")
	bad.MovableBytes = 9999
	if err := s.UpdateRebind(bad); err != nil {
		t.Fatal(err)
	}
	if !hasIssue(s.Audit(testkit.Topology()).Issues, "rebind-bytes") {
		t.Fatal("expected rebind-bytes issue after counter tamper")
	}
}

func TestRebindSnapshotRoundTrip(t *testing.T) {
	s := ledger.New()
	if err := s.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	txn := ledger.RebindTransaction{
		ID: "tx1", ProcessID: "p", TargetNodes: []int{0}, State: ledger.RebindCommitted,
		PolicyGeneration: 1, PublishedGeneration: 2, MovableBytes: 4096, MovedBytes: 4096,
		Exceptions: []ledger.RebindException{{Page: ledger.PageID{ProcessID: "p", MappingID: "m", Index: 1, Generation: 1}, Node: 1, Bytes: 4096, Reason: ledger.RebindReasonPinned}},
	}
	if err := s.PutRebindTransaction(txn); err != nil {
		t.Fatal(err)
	}
	raw, err := s.MarshalSnapshot(testkit.Topology().Fingerprint())
	if err != nil {
		t.Fatal(err)
	}
	restored, err := ledger.UnmarshalSnapshot(raw, testkit.Topology().Fingerprint())
	if err != nil {
		t.Fatal(err)
	}
	got, ok := restored.Rebind("tx1")
	if !ok {
		t.Fatal("rebind transaction missing after snapshot round trip")
	}
	if got.State != ledger.RebindCommitted || got.PublishedGeneration != 2 || len(got.Exceptions) != 1 {
		t.Fatalf("restored txn=%+v", got)
	}
}

func hasIssue(issues []ledger.InvariantIssue, code string) bool {
	for _, issue := range issues {
		if issue.Code == code {
			return true
		}
	}
	return false
}
