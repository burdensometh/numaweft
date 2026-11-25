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
