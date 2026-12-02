// Package policycheck contains end-to-end verification for the wired
// placement policy behavior (required tier / max distance / minimum free,
// stable soft scoring, both page kinds, idempotent replay, JSON/HTTP and
// checkpoint persistence). It lives in its own package so it cannot collide
// with tests injected into the placement or service packages.
package policycheck_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/service"
	"numaweft/topology"
)

// policyCheckBackend is a no-op residency backend for engine-direct tests
// that only exercise ranking and ledger accounting.
type policyCheckBackend struct{}

func (policyCheckBackend) Materialize([]residency.Observation) error { return nil }
func (policyCheckBackend) Move(residency.MoveRequest) (residency.MoveReceipt, error) {
	return residency.MoveReceipt{}, nil
}
func (policyCheckBackend) Observe(string) []residency.Observation      { return nil }
func (policyCheckBackend) InjectMoveFailure(int, string)               {}
func (policyCheckBackend) RelocateExternally(ledger.PageID, int) error { return nil }
func (policyCheckBackend) Snapshot() residency.Snapshot                { return residency.Snapshot{} }
func (policyCheckBackend) Restore(residency.Snapshot) error            { return nil }

func pcRequiredTierPolicy() *placement.Policy {
	return &placement.Policy{Name: "pmem-only", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintRequired}}}
}

func pcSymmetricTopology(t *testing.T) topology.Topology {
	t.Helper()
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true,
			Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20},
			PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{1}, Tier: "dram", Online: true,
			Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20},
			PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20}, 1: {0: 20, 1: 10}}
	top, err := topology.New(nodes, d)
	if err != nil {
		t.Fatal(err)
	}
	return top
}

func pcCandidate(cs []placement.Candidate, node int) *placement.Candidate {
	for i := range cs {
		if cs[i].Node == node {
			return &cs[i]
		}
	}
	return nil
}

func pcHasReason(reasons []string, want string) bool {
	for _, r := range reasons {
		if r == want {
			return true
		}
	}
	return false
}

func pcTopologyRaw(t *testing.T) json.RawMessage {
	t.Helper()
	raw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPCRequiredTierForcesNode(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{
		RequestID: "r1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: pcRequiredTierPolicy(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 2 || r.Tier != "pmem" {
		t.Fatalf("node=%d tier=%s candidates=%+v", r.Node, r.Tier, r.Candidates)
	}
	if len(r.Pages) != 1 || r.Pages[0].Node != 2 {
		t.Fatalf("pages=%+v", r.Pages)
	}
	if r.Policy == nil || r.Policy.Name != "pmem-only" {
		t.Fatalf("effective policy not echoed: %+v", r.Policy)
	}
	for _, node := range []int{0, 1} {
		c := pcCandidate(r.Candidates, node)
		if c == nil || c.Rejected != placement.ReasonRequiredTier {
			t.Fatalf("node %d verdict=%+v (want rejected %s)", node, c, placement.ReasonRequiredTier)
		}
		if !pcHasReason(c.Reasons, placement.ReasonRequiredTier) {
			t.Fatalf("node %d reasons=%v", node, c.Reasons)
		}
	}
	if c := pcCandidate(r.Candidates, 2); c == nil || c.Rejected != "" {
		t.Fatalf("node2 should be eligible: %+v", c)
	}
}

func TestPCMaximumDistanceHardExplainsEachCandidate(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	pol := &placement.Policy{Name: "close", Distance: &placement.DistanceRule{Maximum: 15, Mode: placement.ConstraintRequired}}
	rec, err := s.Allocate(placement.Request{RequestID: "r1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	if rec.Node != 0 {
		t.Fatalf("node=%d candidates=%+v", rec.Node, rec.Candidates)
	}
	if c1 := pcCandidate(rec.Candidates, 1); c1 == nil || c1.Rejected != placement.ReasonMaximumDistance {
		t.Fatalf("node1=%+v want %s", c1, placement.ReasonMaximumDistance)
	}
	if c2 := pcCandidate(rec.Candidates, 2); c2 == nil || c2.Rejected != placement.ReasonMaximumDistance {
		t.Fatalf("node2=%+v want %s", c2, placement.ReasonMaximumDistance)
	}

	// Sources on nodes 0 and 2 make every candidate's worst-case access
	// distance exceed 25, so the hard distance rule rejects all three nodes
	// and the error must explain each one.
	s2 := testkit.Service()
	_ = s2.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0, 4}, AllowedNodes: []int{0, 1, 2}})
	_, err = s2.Allocate(placement.Request{RequestID: "r2", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "tight", Distance: &placement.DistanceRule{Maximum: 25, Mode: placement.ConstraintRequired}}})
	if err == nil {
		t.Fatal("expected all candidates rejected")
	}
	for _, node := range []int{0, 1, 2} {
		want := fmt.Sprintf("node%d=%s", node, placement.ReasonMaximumDistance)
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q missing %q", err.Error(), want)
		}
	}
}

func TestPCMinimumFreeHardFloor(t *testing.T) {
	s := testkit.Service()
	top := testkit.Topology()
	if _, err := s.Ledger().Reserve(ledger.Reservation{ID: "hold0", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: top.Nodes[0].Capacity[topology.Base] - 4096}, top.Nodes[0].Capacity[topology.Base]); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	pol := &placement.Policy{Name: "headroom", MinFree: map[topology.PageKind]uint64{topology.Base: 4096}}
	r, err := s.Allocate(placement.Request{RequestID: "r1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 1 {
		t.Fatalf("node=%d candidates=%+v", r.Node, r.Candidates)
	}
	if c0 := pcCandidate(r.Candidates, 0); c0 == nil || c0.Rejected != placement.ReasonMinimumFree {
		t.Fatalf("node0=%+v want %s", c0, placement.ReasonMinimumFree)
	}
}

func TestPCMinimumFreeRejectsWhenNoNodeHasHeadroom(t *testing.T) {
	top := testkit.Topology()
	l := ledger.New()
	if err := l.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Reserve(ledger.Reservation{ID: "hold", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: top.Nodes[0].Capacity[topology.Base] - 4096}, top.Nodes[0].Capacity[topology.Base]); err != nil {
		t.Fatal(err)
	}
	e := placement.New(func() topology.Topology { return top }, l, policyCheckBackend{})
	req := placement.Request{RequestID: "r1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "strict-headroom", MinFree: map[topology.PageKind]uint64{topology.Base: 8192}}}
	rec, err := e.Allocate(req)
	if err == nil {
		t.Fatalf("expected rejection, receipt=%+v", rec)
	}
	if len(rec.Candidates) != 1 || rec.Candidates[0].Rejected != placement.ReasonMinimumFree {
		t.Fatalf("receipt candidates=%+v", rec.Candidates)
	}
	if !strings.Contains(err.Error(), placement.ReasonMinimumFree) {
		t.Fatalf("error %q missing reason code", err.Error())
	}
	if len(l.AllPages()) != 0 {
		t.Fatal("rejected allocation must not create pages")
	}
}

func TestPCAppliesToHugePages(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{2}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	pol := &placement.Policy{Name: "dram-huge", Tiers: []placement.TierRule{{Tier: "dram", Mode: placement.ConstraintRequired}}}
	r, err := s.Allocate(placement.Request{RequestID: "h1", ProcessID: "p", MappingID: "huge-heap", Kind: topology.Huge, Bytes: 2 << 20, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 1 || r.Kind != topology.Huge || r.PageSize != 2<<20 {
		t.Fatalf("receipt=%+v", r)
	}
	if len(r.Pages) != 1 || r.Pages[0].Bytes != 2<<20 || r.Pages[0].Node != 1 {
		t.Fatalf("huge pages=%+v", r.Pages)
	}
	if u := s.Ledger().Usage(1, topology.Huge); u.Used != 2<<20 || u.Reserved != 0 {
		t.Fatalf("huge usage=%+v", u)
	}
	rep := s.Verify("p")
	if !rep.Healthy || rep.LedgerBytes != 2<<20 || rep.ObservedBytes != 2<<20 {
		t.Fatalf("verify report=%+v", rep)
	}
}

func TestPCSoftTierScoringIsStable(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 2}}); err != nil {
		t.Fatal(err)
	}
	preferPMem := &placement.Policy{Name: "soft-pmem", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintPreferred, Weight: 100}}}
	for i := uint64(0); i < 5; i++ {
		r, err := s.Allocate(placement.Request{
			RequestID: fmt.Sprintf("soft-pmem-%d", i), ProcessID: "p", MappingID: fmt.Sprintf("m-%d", i),
			Kind: topology.Base, Bytes: 4096, Policy: preferPMem,
		})
		if err != nil {
			t.Fatal(err)
		}
		if r.Node != 2 {
			t.Fatalf("iteration %d chose node %d candidates=%+v", i, r.Node, r.Candidates)
		}
		if c0 := pcCandidate(r.Candidates, 0); c0 == nil || c0.Penalty != 100 || !pcHasReason(c0.Reasons, placement.ReasonPreferredTier) {
			t.Fatalf("node0 soft verdict=%+v", c0)
		}
	}
	s2 := testkit.Service()
	_ = s2.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 2}})
	preferDram := &placement.Policy{Name: "soft-dram", Tiers: []placement.TierRule{{Tier: "dram", Mode: placement.ConstraintPreferred, Weight: 100}}}
	r, err := s2.Allocate(placement.Request{RequestID: "soft-dram-1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096, Policy: preferDram})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 0 {
		t.Fatalf("expected dram node0, got node %d candidates=%+v", r.Node, r.Candidates)
	}
}

func TestPCSoftDistancePenalty(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}})
	pol := &placement.Policy{Name: "soft-dist", Distance: &placement.DistanceRule{Maximum: 15, Mode: placement.ConstraintPreferred, Weight: 10}}
	r, err := s.Allocate(placement.Request{RequestID: "d1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 0 {
		t.Fatalf("node=%d", r.Node)
	}
	if c1 := pcCandidate(r.Candidates, 1); c1 == nil || c1.Penalty != 50 || !pcHasReason(c1.Reasons, placement.ReasonDistancePenalty) || c1.Rejected != "" {
		t.Fatalf("node1=%+v (soft violation must stay eligible)", c1)
	}
	if c2 := pcCandidate(r.Candidates, 2); c2 == nil || c2.Penalty != 200 {
		t.Fatalf("node2=%+v penalty want 200", c2)
	}
}

func TestPCHardShareAndSoftShare(t *testing.T) {
	s := testkit.Service()
	_ = s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	hard := &placement.Policy{Name: "share-hard", Share: map[topology.PageKind]placement.ShareRule{
		topology.Base: {HardBytes: 4096, Weight: 1},
	}}
	r1, err := s.Allocate(placement.Request{RequestID: "sh1", ProcessID: "p", MappingID: "m1", Kind: topology.Base, Bytes: 4096, Policy: hard})
	if err != nil {
		t.Fatal(err)
	}
	if r1.Node != 0 {
		t.Fatalf("first placement node=%d", r1.Node)
	}
	r2, err := s.Allocate(placement.Request{RequestID: "sh2", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 4096, Policy: hard})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Node != 1 {
		t.Fatalf("hard share should redirect to node1, got %d candidates=%+v", r2.Node, r2.Candidates)
	}
	if c0 := pcCandidate(r2.Candidates, 0); c0 == nil || c0.Rejected != placement.ReasonHardShare {
		t.Fatalf("node0=%+v want hard-share", c0)
	}

	soft := &placement.Policy{Name: "share-soft", Share: map[topology.PageKind]placement.ShareRule{
		topology.Base: {SoftBytes: 4096, Weight: 1},
	}}
	s2 := testkit.Service()
	_ = s2.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}})
	if _, err := s2.Allocate(placement.Request{RequestID: "ss1", ProcessID: "p", MappingID: "m1", Kind: topology.Base, Bytes: 4096, Policy: soft}); err != nil {
		t.Fatal(err)
	}
	r3, err := s2.Allocate(placement.Request{RequestID: "ss2", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 4096, Policy: soft})
	if err != nil {
		t.Fatal(err)
	}
	if c0 := pcCandidate(r3.Candidates, 0); c0 == nil || c0.Penalty != 1 || !pcHasReason(c0.Reasons, placement.ReasonSoftShare) || c0.Rejected != "" {
		t.Fatalf("node0 soft share verdict=%+v", c0)
	}
}

func TestPCPolicySetBindingsAndRequestName(t *testing.T) {
	s := testkit.Service()
	ps := &placement.PolicySet{
		Default: "pmem-only",
		Policies: map[string]placement.Policy{
			"pmem-only":  {Name: "pmem-only", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintRequired}}},
			"dram-close": {Name: "dram-close", Distance: &placement.DistanceRule{Maximum: 15, Mode: placement.ConstraintRequired}},
		},
		ProcessBindings: map[string]string{"p": "dram-close"},
	}
	if err := s.SetPolicySet(ps); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "b1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 0 || r.Policy == nil || r.Policy.Name != "dram-close" {
		t.Fatalf("binding not applied: node=%d policy=%+v", r.Node, r.Policy)
	}
	r2, err := s.Allocate(placement.Request{RequestID: "b2", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 4096, PolicyName: "pmem-only"})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Node != 2 || r2.Policy == nil || r2.Policy.Name != "pmem-only" {
		t.Fatalf("named policy not applied: node=%d policy=%+v", r2.Node, r2.Policy)
	}
	before := len(s.Ledger().AllPages())
	if _, err := s.Allocate(placement.Request{RequestID: "b3", ProcessID: "p", MappingID: "m3", Kind: topology.Base, Bytes: 4096, PolicyName: "missing"}); err == nil {
		t.Fatal("expected unknown policy error")
	}
	if len(s.Ledger().AllPages()) != before {
		t.Fatal("failed policy resolution mutated the ledger")
	}
}

func TestPCDuplicateRequestReplaysWithoutDoubleCharge(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	pol := pcRequiredTierPolicy()
	req := placement.Request{RequestID: "dup-key", ProcessID: "p", MappingID: "dup-m", Kind: topology.Base, Bytes: 4096, Policy: pol}
	a, err := s.Allocate(req)
	if err != nil {
		t.Fatal(err)
	}
	req2 := req
	req2.Policy = &placement.Policy{Name: "different", Tiers: []placement.TierRule{{Tier: "dram", Mode: placement.ConstraintRequired}}}
	b, err := s.Allocate(req2)
	if err != nil {
		t.Fatal(err)
	}
	if !b.Replayed {
		t.Fatal("duplicate request was not replayed")
	}
	if a.Node != b.Node || a.MappingID != b.MappingID || len(a.Pages) != len(b.Pages) || a.Pages[0].ID != b.Pages[0].ID {
		t.Fatalf("replay differs: a=%+v b=%+v", a, b)
	}
	if pages := s.Ledger().AllPages(); len(pages) != 1 {
		t.Fatalf("ledger has %d pages, want 1", len(pages))
	}
	if u := s.Ledger().Usage(a.Node, topology.Base); u.Used != 4096 || u.Reserved != 0 {
		t.Fatalf("node %d usage after replay=%+v (double charge?)", a.Node, u)
	}
	if row := s.Ledger().Billing(); len(row) != 1 || row[0].Total != 4096 {
		t.Fatalf("billing rows=%+v", row)
	}
}

func TestPCStableTieBreakByNodeID(t *testing.T) {
	top := pcSymmetricTopology(t)
	l := ledger.New()
	if err := l.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	e := placement.New(func() topology.Topology { return top }, l, policyCheckBackend{})
	r, err := e.Allocate(placement.Request{RequestID: "tie1", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "no-rules"}})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 0 {
		t.Fatalf("tie should resolve to node0, got %d candidates=%+v", r.Node, r.Candidates)
	}
}

func TestPCRouterInlinePolicyAndRejectionPayload(t *testing.T) {
	r := service.NewRouter()
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: pcTopologyRaw(t)}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	alloc := placement.Request{
		RequestID: "a-inline", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "pmem-only", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintRequired}}},
	}
	got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &alloc})
	if !got.OK {
		t.Fatal(got.Error)
	}
	rec, ok := got.Result.(placement.Receipt)
	if !ok {
		t.Fatalf("result type %T", got.Result)
	}
	if rec.Node != 2 {
		t.Fatalf("inline policy chose node %d", rec.Node)
	}

	bad := placement.Request{
		RequestID: "a-bad", ProcessID: "p", MappingID: "m-bad", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "never", Tiers: []placement.TierRule{{Tier: "xram", Mode: placement.ConstraintRequired}}},
	}
	badResp := r.Handle(service.Request{ID: "4", Op: "allocate", Allocation: &bad})
	if badResp.OK {
		t.Fatalf("expected failure, response=%+v", badResp)
	}
	for _, node := range []string{"node0=", "node1=", "node2="} {
		if !strings.Contains(badResp.Error, node) || !strings.Contains(badResp.Error, placement.ReasonRequiredTier) {
			t.Fatalf("error %q missing per-candidate explanation", badResp.Error)
		}
	}
	failed, ok := badResp.Result.(placement.Receipt)
	if !ok || len(failed.Candidates) != 3 {
		t.Fatalf("failure result=%#v", badResp.Result)
	}
	for _, c := range failed.Candidates {
		if c.Rejected != placement.ReasonRequiredTier {
			t.Fatalf("candidate node %d rejected=%q reasons=%v", c.Node, c.Rejected, c.Reasons)
		}
	}
}

func TestPCRouterSetPolicyAndNamedAllocation(t *testing.T) {
	r := service.NewRouter()
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: pcTopologyRaw(t)}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	ps := &placement.PolicySet{
		Default: "close",
		Policies: map[string]placement.Policy{
			"close": {Name: "close", Distance: &placement.DistanceRule{Maximum: 15, Mode: placement.ConstraintRequired}},
		},
	}
	if setResp := r.Handle(service.Request{ID: "3", Op: "set_policy", PolicySet: ps}); !setResp.OK {
		t.Fatal(setResp.Error)
	}
	alloc := placement.Request{RequestID: "a-named", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096, PolicyName: "close"}
	got := r.Handle(service.Request{ID: "4", Op: "allocate", Allocation: &alloc})
	if !got.OK {
		t.Fatal(got.Error)
	}
	rec := got.Result.(placement.Receipt)
	if rec.Node != 0 || rec.Policy == nil || rec.Policy.Name != "close" {
		t.Fatalf("named policy placement=%+v", rec)
	}

	ps2 := &placement.PolicySet{Default: "pmem", Policies: map[string]placement.Policy{
		"pmem": {Name: "pmem", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintRequired}}},
	}}
	if got := r.Handle(service.Request{ID: "5", Op: "load_policy", Policies: ps2}); !got.OK {
		t.Fatal(got.Error)
	}
	alloc2 := placement.Request{RequestID: "a-default", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 4096}
	got2 := r.Handle(service.Request{ID: "6", Op: "allocate", Allocation: &alloc2})
	if !got2.OK {
		t.Fatal(got2.Error)
	}
	rec2 := got2.Result.(placement.Receipt)
	if rec2.Node != 2 || rec2.Policy == nil || rec2.Policy.Name != "pmem" {
		t.Fatalf("default policy after reload placement=%+v", rec2)
	}
}

func TestPCCheckpointPreservesPolicySet(t *testing.T) {
	s := testkit.Service()
	ps := &placement.PolicySet{
		Default: "dram-close",
		Policies: map[string]placement.Policy{
			"dram-close": {Name: "dram-close", Distance: &placement.DistanceRule{Maximum: 15, Mode: placement.ConstraintRequired}},
		},
		ProcessBindings: map[string]string{"p": "dram-close"},
	}
	if err := s.SetPolicySet(ps); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}); err != nil {
		t.Fatal(err)
	}
	r, err := s.Allocate(placement.Request{RequestID: "cp1", ProcessID: "p", MappingID: "m1", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if r.Node != 0 {
		t.Fatalf("pre-checkpoint placement node=%d", r.Node)
	}
	path := filepath.Join(t.TempDir(), "policy-checkpoint.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	reopened, err := service.Reopen(path)
	if err != nil {
		t.Fatal(err)
	}
	cat := reopened.PolicyCatalog()
	if cat == nil || cat.Default != "dram-close" || cat.ProcessBindings["p"] != "dram-close" {
		t.Fatalf("policy catalog not restored: %+v", cat)
	}
	r2, err := reopened.Allocate(placement.Request{RequestID: "cp2", ProcessID: "p", MappingID: "m2", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Node != 0 || r2.Policy == nil || r2.Policy.Name != "dram-close" {
		t.Fatalf("post-reopen placement=%+v", r2)
	}
	if rep := reopened.Verify("p"); !rep.Healthy {
		t.Fatalf("verify after reopen unhealthy: %+v", rep)
	}
}

func TestPCPolicyJSONShape(t *testing.T) {
	pol := placement.Policy{
		Name:     "shape",
		Tiers:    []placement.TierRule{{Tier: "dram", Mode: placement.ConstraintRequired, Weight: 3}},
		Distance: &placement.DistanceRule{Maximum: 20, Mode: placement.ConstraintPreferred, Weight: 2},
		Share: map[topology.PageKind]placement.ShareRule{
			topology.Huge: {SoftBytes: 1 << 20, HardBytes: 4 << 20, Weight: 7},
		},
		MinFree:     map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20},
		SpreadNodes: 2,
	}
	raw, err := json.Marshal(pol)
	if err != nil {
		t.Fatal(err)
	}
	var back placement.Policy
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.Distance.Maximum != 20 || back.Distance.Weight != 2 || back.SpreadNodes != 2 {
		t.Fatalf("round trip lost fields: %+v", back)
	}
	if back.MinFree[topology.Huge] != 2<<20 || back.Share[topology.Huge].HardBytes != 4<<20 {
		t.Fatalf("kind-keyed maps lost values: %+v", back)
	}
}

func TestPCHTTPPolicyOperations(t *testing.T) {
	router := service.NewRouter()
	srv := httptest.NewServer(service.NewHTTPServer(router).Handler())
	defer srv.Close()

	post := func(q service.Request) (int, map[string]any) {
		body, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.Post(srv.URL+"/v1/operations", "application/json", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode response %q: %v", raw, err)
		}
		return resp.StatusCode, out
	}

	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	if status, out := post(service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); status != http.StatusOK || out["ok"] != true {
		t.Fatalf("load_topology status=%d out=%v", status, out)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1, 2}}
	if status, out := post(service.Request{ID: "2", Op: "register_process", Process: &p}); status != http.StatusOK || out["ok"] != true {
		t.Fatalf("register status=%d out=%v", status, out)
	}
	alloc := placement.Request{
		RequestID: "http-ok", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "pmem", Tiers: []placement.TierRule{{Tier: "pmem", Mode: placement.ConstraintRequired}}},
	}
	status, out := post(service.Request{ID: "3", Op: "allocate", Allocation: &alloc})
	if status != http.StatusOK || out["ok"] != true {
		t.Fatalf("policy allocate status=%d out=%v", status, out)
	}
	result, _ := out["result"].(map[string]any)
	if result["node"].(float64) != 2 {
		t.Fatalf("http policy placement result=%v", result)
	}

	bad := placement.Request{
		RequestID: "http-bad", ProcessID: "p", MappingID: "m-bad", Kind: topology.Base, Bytes: 4096,
		Policy: &placement.Policy{Name: "never", Tiers: []placement.TierRule{{Tier: "xram", Mode: placement.ConstraintRequired}}},
	}
	status, out = post(service.Request{ID: "4", Op: "allocate", Allocation: &bad})
	if status != http.StatusConflict || out["ok"] != false {
		t.Fatalf("rejection status=%d out=%v", status, out)
	}
	errText, _ := out["error"].(string)
	if !strings.Contains(errText, placement.ReasonRequiredTier) {
		t.Fatalf("http error %q lacks reason codes", errText)
	}
	failed, _ := out["result"].(map[string]any)
	cands, _ := failed["candidates"].([]any)
	if len(cands) != 3 {
		t.Fatalf("http rejection candidates=%v", failed["candidates"])
	}
}
