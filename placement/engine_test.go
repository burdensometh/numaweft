package placement_test

import (
	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/topology"
	"testing"
)

func TestPlacementPrefersDistanceThenTier(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{2}, AllowedNodes: []int{0, 1, 2}, PreferredTiers: []string{"dram", "pmem"}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "r1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 1 {
		t.Fatalf("node=%d candidates=%+v", r.Node, r.Candidates)
	}
	if len(r.Pages) != 2 {
		t.Fatalf("pages=%d", len(r.Pages))
	}
}
func TestPlacementIdempotent(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0}})
	req := placement.Request{RequestID: "same", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}
	a, err := s.Allocate(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Allocate(req)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Replayed || a.Pages[0].ID != b.Pages[0].ID {
		t.Fatalf("not replayed: %+v", b)
	}
	if len(s.Ledger().AllPages()) != 1 {
		t.Fatal("duplicate page")
	}
}
func TestHugePageAlignment(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0}})
	_, err := s.Allocate(placement.Request{RequestID: "bad", ProcessID: "p", MappingID: "m", Kind: topology.Huge, Bytes: (2 << 20) + 4096})
	if err == nil {
		t.Fatal("expected alignment error")
	}
}
func TestCapacityIncludesReservations(t *testing.T) {
	top := testkit.Topology()
	l := ledger.New()
	b := sizedBackend{}
	_ = l.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}})
	_, err := l.Reserve(ledger.Reservation{ID: "held", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: top.Nodes[0].Capacity[topology.Base]}, top.Nodes[0].Capacity[topology.Base])
	if err != nil {
		t.Fatal(err)
	}
	e := placement.New(func() topology.Topology { return top }, l, b)
	_, err = e.Allocate(placement.Request{RequestID: "r", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err == nil {
		t.Fatal("expected capacity rejection")
	}
}

type sizedBackend struct{}

func (sizedBackend) Materialize([]residency.Observation) error { return nil }
func (sizedBackend) Move(residency.MoveRequest) (residency.MoveReceipt, error) {
	return residency.MoveReceipt{}, nil
}
func (sizedBackend) Observe(string) []residency.Observation      { return nil }
func (sizedBackend) InjectMoveFailure(int, string)               {}
func (sizedBackend) RelocateExternally(ledger.PageID, int) error { return nil }
func (sizedBackend) Release(ledger.PageID) error                 { return nil }
func (sizedBackend) Rematerialize(residency.Observation) error   { return nil }
func (sizedBackend) Snapshot() residency.Snapshot                { return residency.Snapshot{} }
func (sizedBackend) Restore(residency.Snapshot) error            { return nil }
