package ledger_test

import (
	"encoding/json"
	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/topology"
	"testing"
)

func TestSnapshotChecksum(t *testing.T) {
	s := ledger.New()
	if err := s.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	fp := testkit.Topology().Fingerprint()
	b, err := s.MarshalSnapshot(fp)
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err = json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	v["checksum"] = "deadbeef"
	bad, _ := json.Marshal(v)
	if _, err := ledger.UnmarshalSnapshot(bad, fp); err == nil {
		t.Fatal("expected checksum error")
	}
}
func TestSnapshotTopologyBinding(t *testing.T) {
	s := ledger.New()
	b, err := s.MarshalSnapshot(testkit.Topology().Fingerprint())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.UnmarshalSnapshot(b, "other"); err == nil {
		t.Fatal("expected topology mismatch")
	}
}

// TestSnapshotRebuildsHotIndex ensures both the current v2 and legacy v1
// snapshot formats reconstruct a working hotness index on reopen: persisted
// state carries no derived index, so queries must be rebuilt identically.
func TestSnapshotRebuildsHotIndex(t *testing.T) {
	fp := testkit.Topology().Fingerprint()
	build := func() *ledger.Store {
		s := ledger.New()
		if err := s.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateMapping(ledger.Mapping{ID: "m", ProcessID: "p", Kind: topology.Base, Length: 3 * 4096, PageSize: 4096}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Reserve(ledger.Reservation{ID: "r", ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: 3 * 4096}, 1<<20); err != nil {
			t.Fatal(err)
		}
		pages := []ledger.Page{
			{ID: ledger.PageID{ProcessID: "p", MappingID: "m", Index: 0, Generation: 1}, Node: 0, Kind: topology.Base, Bytes: 4096, Hotness: 3},
			{ID: ledger.PageID{ProcessID: "p", MappingID: "m", Index: 1, Generation: 1}, Node: 0, Kind: topology.Base, Bytes: 4096, Hotness: 9},
			{ID: ledger.PageID{ProcessID: "p", MappingID: "m", Index: 2, Generation: 1}, Node: 0, Kind: topology.Base, Bytes: 4096, Hotness: 0},
		}
		if _, err := s.CommitPages("r", pages); err != nil {
			t.Fatal(err)
		}
		return s
	}
	check := func(t *testing.T, reopened *ledger.Store) {
		t.Helper()
		if got := reopened.PageCount("p"); got != 3 {
			t.Fatalf("page count=%d", got)
		}
		hot := reopened.HotPagesForProcess("p", 5)
		if len(hot) != 1 || hot[0].Hotness != 9 {
			t.Fatalf("threshold query after reopen: %+v", hot)
		}
		all := reopened.HotPagesForProcess("p", 0)
		if len(all) != 3 || all[0].Hotness != 9 || all[2].Hotness != 0 {
			t.Fatalf("ordered query after reopen: %+v", all)
		}
	}

	v2, err := build().MarshalSnapshot(fp)
	if err != nil {
		t.Fatal(err)
	}
	reopenedV2, err := ledger.UnmarshalSnapshot(v2, fp)
	if err != nil {
		t.Fatal(err)
	}
	check(t, reopenedV2)

	// Hand-roll a v1 envelope to exercise the legacy decode path as well.
	type v1 struct {
		Version             int                              `json:"version"`
		TopologyFingerprint string                           `json:"topology_fingerprint"`
		Generation          uint64                           `json:"generation"`
		Processes           map[string]ledger.Process        `json:"processes"`
		Mappings            map[string]ledger.Mapping        `json:"mappings"`
		Pages               map[string]ledger.Page           `json:"pages"`
		Batches             map[string]ledger.MigrationBatch `json:"batches"`
	}
	original := build()
	payload := v1{
		Version: 1, TopologyFingerprint: fp, Generation: original.Generation,
		Processes: map[string]ledger.Process{}, Mappings: map[string]ledger.Mapping{},
		Pages: map[string]ledger.Page{}, Batches: map[string]ledger.MigrationBatch{},
	}
	for id, p := range original.Processes {
		payload.Processes[id] = p
	}
	for id, m := range original.Mappings {
		payload.Mappings[id] = m
	}
	for id, pg := range original.Pages {
		payload.Pages[id] = pg
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	reopenedV1, err := ledger.UnmarshalSnapshot(raw, fp)
	if err != nil {
		t.Fatal(err)
	}
	check(t, reopenedV1)
}
