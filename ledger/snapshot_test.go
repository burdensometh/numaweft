package ledger_test

import (
	"encoding/json"
	"numaweft/internal/testkit"
	"numaweft/ledger"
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
