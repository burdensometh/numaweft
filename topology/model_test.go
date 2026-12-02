package topology_test

import (
	"numaweft/internal/testkit"
	"numaweft/topology"
	"testing"
)

func TestAsymmetricDistanceRoundTrip(t *testing.T) {
	in := testkit.Topology()
	b, err := topology.Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := topology.Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := out.Distance(0, 1); got != 20 {
		t.Fatalf("0->1=%d", got)
	}
	if got, _ := out.Distance(1, 0); got != 21 {
		t.Fatalf("1->0=%d", got)
	}
	if in.Fingerprint() != out.Fingerprint() {
		t.Fatalf("fingerprints differ")
	}
}
func TestV1SymmetricMigration(t *testing.T) {
	raw := []byte(`{"version":1,"nodes":[{"id":0,"cpus":[0],"tier":"dram","base_capacity":8192,"huge_capacity":2097152},{"id":1,"cpus":[1],"tier":"dram","base_capacity":8192,"huge_capacity":2097152}],"distance_matrix":{"0":{"0":10,"1":22},"1":{"1":10}}}`)
	got, err := topology.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := got.Distance(1, 0); d != 22 {
		t.Fatalf("reverse distance=%d", d)
	}
}
func TestCPUList(t *testing.T) {
	got, err := topology.ParseCPUList("0-2,4,6-7")
	if err != nil {
		t.Fatal(err)
	}
	want := []int{0, 1, 2, 4, 6, 7}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v", got)
		}
	}
}
func TestRejectDuplicateCPU(t *testing.T) {
	top := testkit.Topology()
	n := top.Nodes[1]
	n.CPUs = []int{1, 2}
	top.Nodes[1] = n
	if err := top.Validate(); err == nil {
		t.Fatal("expected duplicate cpu error")
	}
}

func TestUpgradeDirectionalPreservesSymmetry(t *testing.T) {
	top := symmetricTopology(t)
	top.Version = 1
	res, err := top.UpgradeDirectional(top.Epoch)
	if err != nil {
		t.Fatal(err)
	}
	if top.Version != 2 || res.DistanceCount != 4 {
		t.Fatalf("version=%d count=%d", top.Version, res.DistanceCount)
	}
	// Every direction keeps the value recorded before the upgrade.
	if d, _ := top.Distance(1, 0); d != 20 {
		t.Fatalf("1->0=%d", d)
	}
	if d, _ := top.Distance(0, 1); d != 20 {
		t.Fatalf("0->1=%d", d)
	}
}

func TestUpgradeRefusesToGuessMissingDistance(t *testing.T) {
	top := symmetricTopology(t)
	top.Version = 1
	// Remove both directions of 0 <-> 1 so neither side can supply the value.
	delete(top.Distances[0], 1)
	delete(top.Distances[1], 0)
	if _, err := top.UpgradeDirectional(top.Epoch); err == nil {
		t.Fatal("expected refusal to guess a missing distance")
	}
	// The failed upgrade must not have mutated the topology.
	if top.Version != 1 {
		t.Fatalf("version changed to %d", top.Version)
	}
}

func TestUpgradeEpochConflict(t *testing.T) {
	top := symmetricTopology(t)
	top.Version = 1
	if _, err := top.UpgradeDirectional(top.Epoch + 1); err == nil {
		t.Fatal("expected epoch conflict")
	}
}

func symmetricTopology(t *testing.T) topology.Topology {
	t.Helper()
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20}, 1: {0: 20, 1: 10}}
	top, err := topology.New(nodes, d)
	if err != nil {
		t.Fatal(err)
	}
	return top
}
