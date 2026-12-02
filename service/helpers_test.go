package service_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"numaweft/service"
)

func readJSON(path string) (map[string]any, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	return raw, nil
}

func cloneMap(in map[string]any) map[string]any {
	b, _ := json.Marshal(in)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out
}

// rewriteCheckpointWithChecksum recomputes the canonical sha256 over
// {topology, ledger, residency}, matching service.canonicalCheckpoint.
func rewriteCheckpointWithChecksum(t *testing.T, path string, raw map[string]any) error {
	t.Helper()
	body := map[string]any{
		"topology":  raw["topology"],
		"ledger":    raw["ledger"],
		"residency": raw["residency"],
	}
	canonical, err := json.Marshal(body)
	if err != nil {
		return err
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, canonical); err != nil {
		return err
	}
	sum := sha256.Sum256(compact.Bytes())
	raw["checksum"] = hex.EncodeToString(sum[:])
	data, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

var _ = filepath.Separator
var _ = service.New
