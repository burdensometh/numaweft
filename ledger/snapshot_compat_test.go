package ledger_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/topology"
)

// TestSnapshotV2ReservationCompat builds a version-2 snapshot containing the
// legacy "reservations" payload and verifies it decodes into lifecycle quotes:
// surviving reservations are open quotes that still hold capacity.
func TestSnapshotV2ReservationCompat(t *testing.T) {
	fp := testkit.Topology().Fingerprint()
	created := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	deadline := created.Add(time.Minute)
	payload := map[string]any{
		"generation": 7,
		"processes": []map[string]any{
			{"id": "p", "allowed_nodes": []int{0}, "state": "active", "policy_generation": 1, "created_at": created},
		},
		"mappings": []any{},
		"pages":    []any{},
		"reservations": []map[string]any{
			{"id": "held", "process_id": "p", "node": 0, "kind": "base", "bytes": 4096, "expires_at": deadline, "purpose": "allocation"},
		},
		"batches":  []any{},
		"receipts": map[string]any{},
	}
	raw, _ := json.Marshal(payload)
	envelope := map[string]any{
		"version":              2,
		"topology_fingerprint": fp,
		"created_at":           created,
		"payload":              json.RawMessage(raw),
		"checksum":             checksumHex(t, raw),
	}
	data, _ := json.Marshal(envelope)
	s, err := ledger.UnmarshalSnapshot(data, fp)
	if err != nil {
		t.Fatalf("v2 decode: %v", err)
	}
	q, ok := s.Quote("held")
	if !ok || q.State != ledger.QuoteOffered {
		t.Fatalf("quote=%+v ok=%v", q, ok)
	}
	u := s.Usage(0, topology.Base)
	if u.Reserved != 4096 {
		t.Fatalf("reserved=%d", u.Reserved)
	}
	// Re-marshaling produces the current version with a clock and quote list.
	out, err := s.MarshalSnapshot(fp)
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		Version int `json:"version"`
	}
	_ = json.Unmarshal(out, &probe)
	if probe.Version != 3 {
		t.Fatalf("upgraded version=%d", probe.Version)
	}
}

// TestSnapshotV2ExpiredReservationSwept verifies a legacy reservation whose
// deadline is already past decodes as an expired, non-capacity-holding quote.
func TestSnapshotV2ExpiredReservationSwept(t *testing.T) {
	fp := testkit.Topology().Fingerprint()
	created := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	payload := map[string]any{
		"generation": 3,
		"processes": []map[string]any{
			{"id": "p", "allowed_nodes": []int{0}, "state": "active", "policy_generation": 1, "created_at": created},
		},
		"mappings": []any{},
		"pages":    []any{},
		"reservations": []map[string]any{
			{"id": "stale", "process_id": "p", "node": 0, "kind": "base", "bytes": 4096, "expires_at": created.Add(-time.Second), "purpose": "allocation"},
		},
		"batches":  []any{},
		"receipts": map[string]any{},
	}
	raw, _ := json.Marshal(payload)
	envelope := map[string]any{
		"version":              2,
		"topology_fingerprint": fp,
		"created_at":           created,
		"payload":              json.RawMessage(raw),
		"checksum":             checksumHex(t, raw),
	}
	data, _ := json.Marshal(envelope)
	s, err := ledger.UnmarshalSnapshot(data, fp)
	if err != nil {
		t.Fatalf("v2 decode: %v", err)
	}
	q, ok := s.Quote("stale")
	if !ok || q.State != ledger.QuoteExpired {
		t.Fatalf("quote=%+v ok=%v", q, ok)
	}
	if u := s.Usage(0, topology.Base); u.Reserved != 0 {
		t.Fatalf("expired reservation still holds %d", u.Reserved)
	}
}

func checksumHex(t *testing.T, raw []byte) string {
	t.Helper()
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(compact.Bytes())
	return hex.EncodeToString(sum[:])
}
