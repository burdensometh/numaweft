package verify_test

import (
	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/topology"
	"testing"
)

func TestDetectExternalDrift(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	a, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Backend().RelocateExternally(a.Pages[0].ID, 1); err != nil {
		t.Fatal(err)
	}
	r := s.Verify("p")
	if r.Healthy || r.Counts["node-drift"] != 1 {
		t.Fatalf("report=%+v", r)
	}
}
func TestHealthyTotals(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0}})
	_, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	r := s.Verify("p")
	if !r.Healthy || r.LedgerBytes != 8192 || r.ObservedBytes != 8192 || r.ChargedBytes != 8192 {
		t.Fatalf("report=%+v", r)
	}
}
