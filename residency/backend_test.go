package residency_test

import (
	"testing"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

func obs(gen uint64) residency.Observation {
	id := ledger.PageID{ProcessID: "p", MappingID: "m", Index: 0, Generation: gen}
	return residency.Observation{Page: id, Node: 0, Kind: topology.Base, Bytes: 4096, Generation: gen}
}

func TestReleaseGenerationGuards(t *testing.T) {
	b := residency.NewSynthetic()
	if err := b.Materialize([]residency.Observation{obs(1)}); err != nil {
		t.Fatal(err)
	}
	id := obs(1).Page
	stale := id
	stale.Generation = 7
	if err := b.Release(stale); err == nil {
		t.Fatal("release of a non-existent generation must fail")
	}
	if len(b.Observe("p")) != 1 {
		t.Fatal("failed release mutated backend state")
	}
	if err := b.Release(id); err != nil {
		t.Fatalf("release gen 1: %v", err)
	}
	if len(b.Observe("p")) != 0 {
		t.Fatal("backend still observes released page")
	}
	// Rematerialize is the rollback path.
	if err := b.Rematerialize(obs(1)); err != nil {
		t.Fatal(err)
	}
	if len(b.Observe("p")) != 1 {
		t.Fatal("rollback did not restore the observation")
	}
}

func TestReleaseCannotEvictNewerGeneration(t *testing.T) {
	b := residency.NewSynthetic()
	if err := b.Materialize([]residency.Observation{obs(2)}); err != nil {
		t.Fatal(err)
	}
	old := obs(1).Page
	if err := b.Release(old); err == nil {
		t.Fatal("stale generation release must not evict the live generation 2")
	}
	if got := b.Observe("p"); len(got) != 1 || got[0].Page.Generation != 2 {
		t.Fatalf("backend state corrupted: %+v", got)
	}
}
