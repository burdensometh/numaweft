package service

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/topology"
)

// testTopology builds the same three-node topology as internal/testkit,
// duplicated here because that package imports service and would create an
// import cycle in this internal test.
func testTopology() topology.Topology {
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0, 1}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 1, CPUs: []int{2, 3}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 64 << 10, topology.Huge: 8 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
		{ID: 2, CPUs: []int{4, 5}, Tier: "pmem", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 256 << 10, topology.Huge: 16 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10, 1: 20, 2: 35}, 1: {0: 21, 1: 10, 2: 30}, 2: {0: 36, 1: 31, 2: 10}}
	tpop, err := topology.New(nodes, d)
	if err != nil {
		panic(err)
	}
	return tpop
}

// checksumOf mirrors the checksum calculation used by the production writer.
func checksumOf(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// signedCheckpoint serializes one whole generation and signs it, so tests can
// create checksum-valid inputs that are nevertheless internally broken.
func signedCheckpoint(t *testing.T, tpop topology.Topology, l *ledger.Store, snap residency.Snapshot) []byte {
	t.Helper()
	raw, err := l.MarshalSnapshot(tpop.Fingerprint())
	if err != nil {
		t.Fatal(err)
	}
	return assembleCheckpoint(t, tpop, raw, snap)
}

func assembleCheckpoint(t *testing.T, tpop topology.Topology, raw json.RawMessage, snap residency.Snapshot) []byte {
	t.Helper()
	body := checkpointBody{Topology: tpop, Ledger: raw, Residency: snap}
	canonical, err := canonicalCheckpoint(body)
	if err != nil {
		t.Fatal(err)
	}
	c := checkpoint{Version: 1, Topology: tpop, Ledger: raw, Residency: snap, Checksum: checksumOf(canonical)}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// healthyStack produces a topology, ledger and synthetic backend whose pages
// are materialized, so the whole generation passes cross-component verify.
func healthyStack(t *testing.T) (topology.Topology, *ledger.Store, *residency.Synthetic) {
	t.Helper()
	tpop := testTopology()
	l := ledger.New()
	if err := l.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	b := residency.NewSynthetic()
	engine := placement.New(func() topology.Topology { return tpop }, l, b)
	r, err := engine.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Observe("")) != len(r.Pages) {
		t.Fatal("test setup: pages were not materialized")
	}
	return tpop, l, b
}

func TestLoadAndValidateGenerationRejectsEachComponent(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T) []byte
		part  string
	}{
		{
			name: "bad checksum",
			build: func(t *testing.T) []byte {
				tpop, l, b := healthyStack(t)
				data := signedCheckpoint(t, tpop, l, b.Snapshot())
				var m map[string]any
				if err := json.Unmarshal(data, &m); err != nil {
					t.Fatal(err)
				}
				m["checksum"] = "00"
				bad, _ := json.Marshal(m)
				return bad
			},
			part: "checksum",
		},
		{
			name: "invalid topology despite valid checksum",
			build: func(t *testing.T) []byte {
				tpop, l, b := healthyStack(t)
				tpop.Version = 99
				return signedCheckpoint(t, tpop, l, b.Snapshot())
			},
			part: "topology",
		},
		{
			name: "ledger bound to a different topology fingerprint",
			build: func(t *testing.T) []byte {
				tpop, l, b := healthyStack(t)
				other := testTopology()
				other.Epoch++
				raw, err := l.MarshalSnapshot(other.Fingerprint())
				if err != nil {
					t.Fatal(err)
				}
				// The outer checksum stays internally consistent; only the
				// ledger/topology binding is broken, proving components cannot
				// be silently recombined.
				return assembleCheckpoint(t, tpop, raw, b.Snapshot())
			},
			part: "ledger",
		},
		{
			name: "duplicate residency page",
			build: func(t *testing.T) []byte {
				tpop, l, b := healthyStack(t)
				snap := b.Snapshot()
				snap.Pages = append(append([]residency.Observation(nil), snap.Pages...), snap.Pages[0])
				return signedCheckpoint(t, tpop, l, snap)
			},
			part: "residency",
		},
		{
			name: "ledger and residency disagree",
			build: func(t *testing.T) []byte {
				tpop, l, b := healthyStack(t)
				snap := b.Snapshot()
				snap.Pages[0].Node = 1
				return signedCheckpoint(t, tpop, l, snap)
			},
			part: "verification",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "generation.json")
			if err := os.WriteFile(path, tc.build(t), 0644); err != nil {
				t.Fatal(err)
			}
			_, _, _, err := loadAndValidateGeneration(path)
			if err == nil {
				t.Fatal("invalid generation must not validate")
			}
			if !strings.Contains(strings.ToLower(err.Error()), tc.part) {
				t.Fatalf("error %v should identify the failed %s component", err, tc.part)
			}
		})
	}
}

// silentBackend implements residency.Backend with no materialized pages, so a
// ledger that holds pages fails cross-component verification at publish time.
type silentBackend struct{}

func (silentBackend) Materialize([]residency.Observation) error { return nil }
func (silentBackend) Move(residency.MoveRequest) (residency.MoveReceipt, error) {
	return residency.MoveReceipt{}, nil
}
func (silentBackend) Observe(string) []residency.Observation      { return nil }
func (silentBackend) InjectMoveFailure(int, string)               {}
func (silentBackend) RelocateExternally(ledger.PageID, int) error { return nil }
func (silentBackend) Snapshot() residency.Snapshot                { return residency.Snapshot{} }
func (silentBackend) Restore(residency.Snapshot) error            { return nil }

func TestSaveCheckpointAbortsWhenPublishGateFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	svc, err := New(testTopology())
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	// Publish one known-good generation so there is something to protect.
	if err := svc.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile(filepath.Join(path, "current.json"))
	if err != nil {
		t.Fatal(err)
	}

	// A ledger page with no matching residency observation cannot verify, so
	// the new generation must never be promoted.
	tpop := testTopology()
	l := ledger.New()
	if err := l.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	b := residency.NewSynthetic()
	engine := placement.New(func() topology.Topology { return tpop }, l, b)
	if _, err := engine.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	err = saveCheckpoint(path, tpop, l, silentBackend{})
	if err == nil {
		t.Fatal("publish must fail cross-component verification")
	}
	if !strings.Contains(err.Error(), "publish aborted") || !strings.Contains(err.Error(), "verification") {
		t.Fatalf("error must explain the aborted publish, got %v", err)
	}

	// The committed generation is byte-identical and still validates.
	after, err := os.ReadFile(filepath.Join(path, "current.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(committed) {
		t.Fatal("committed current generation changed after a failed publish")
	}
	if _, err := os.Stat(filepath.Join(path, "previous.json")); !os.IsNotExist(err) {
		t.Fatal("a failed publish must not retire the current generation")
	}
	if entries, _ := os.ReadDir(path); len(entries) != 2 {
		names := []string{}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("failed publish left files %v; only current.json and manifest.json expected", names)
	}
	reopened, err := Reopen(path)
	if err != nil {
		t.Fatalf("reopen after aborted publish failed: %v", err)
	}
	if report := reopened.Verify(""); !report.Healthy {
		t.Fatalf("protected generation no longer verifies: %+v", report.Issues)
	}
}

// TestAbortedPublishLeavesCurrentIntact simulates a crash after the staging
// file was written but before rotation: no generation pointer may move.
func TestAbortedPublishLeavesCurrentIntact(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	svc, err := New(testTopology())
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile(filepath.Join(path, "current.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, ".staging-aborted.tmp"), []byte("{truncated"), 0644); err != nil {
		t.Fatal(err)
	}
	reopened, warning, err := ReopenWithWarning(path)
	if err != nil {
		t.Fatal(err)
	}
	if warning != "" {
		t.Fatalf("valid current must not warn: %q", warning)
	}
	if len(reopened.Ledger().AllPages()) != 1 {
		t.Fatal("reopen picked up staging data")
	}
	after, err := os.ReadFile(filepath.Join(path, "current.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(committed) {
		t.Fatal("committed current generation changed")
	}

	// The next successful publish prunes the staging file and rotates.
	if _, err := reopened.Allocate(placement.Request{RequestID: "b", ProcessID: "p", MappingID: "m-b", Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(path, ".staging-aborted.tmp")); !os.IsNotExist(err) {
		t.Fatal("staging leftover was not pruned on the next publish")
	}
	if _, err := os.Stat(filepath.Join(path, "previous.json")); err != nil {
		t.Fatalf("rotation did not retain the previous generation: %v", err)
	}
}
