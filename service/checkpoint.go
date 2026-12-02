package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/topology"
)

type checkpoint struct {
	Version   int                  `json:"version"`
	CreatedAt time.Time            `json:"created_at"`
	Topology  topology.Topology    `json:"topology"`
	Ledger    json.RawMessage      `json:"ledger"`
	Residency residency.Snapshot   `json:"residency"`
	Policies  *placement.PolicySet `json:"policies,omitempty"`
	Checksum  string               `json:"checksum"`
}
type checkpointBody struct {
	Topology  topology.Topology    `json:"topology"`
	Ledger    json.RawMessage      `json:"ledger"`
	Residency residency.Snapshot   `json:"residency"`
	Policies  *placement.PolicySet `json:"policies,omitempty"`
}

func saveCheckpoint(path string, t topology.Topology, l *ledger.Store, b residency.Backend, ps *placement.PolicySet) error {
	raw, err := l.MarshalSnapshot(t.Fingerprint())
	if err != nil {
		return err
	}
	body := checkpointBody{Topology: t, Ledger: raw, Residency: b.Snapshot(), Policies: ps}
	canonical, err := canonicalCheckpoint(body)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(canonical)
	c := checkpoint{Version: 1, CreatedAt: time.Now().UTC(), Topology: t, Ledger: raw, Residency: body.Residency, Policies: ps, Checksum: hex.EncodeToString(sum[:])}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".checkpoint-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	ok := false
	defer func() {
		tmp.Close()
		if !ok {
			_ = os.Remove(name)
		}
	}()
	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(name, path); err != nil {
		return err
	}
	ok = true
	return nil
}
func loadCheckpoint(path string) (topology.Topology, *ledger.Store, *residency.Synthetic, *placement.PolicySet, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return topology.Topology{}, nil, nil, nil, err
	}
	var c checkpoint
	if err = json.Unmarshal(b, &c); err != nil {
		return topology.Topology{}, nil, nil, nil, err
	}
	if c.Version != 1 {
		return topology.Topology{}, nil, nil, nil, fmt.Errorf("unsupported checkpoint version %d", c.Version)
	}
	body := checkpointBody{Topology: c.Topology, Ledger: c.Ledger, Residency: c.Residency, Policies: c.Policies}
	canonical, _ := canonicalCheckpoint(body)
	sum := sha256.Sum256(canonical)
	if hex.EncodeToString(sum[:]) != c.Checksum {
		return topology.Topology{}, nil, nil, nil, errors.New("checkpoint checksum mismatch")
	}
	if err = c.Topology.Validate(); err != nil {
		return topology.Topology{}, nil, nil, nil, err
	}
	l, err := ledger.UnmarshalSnapshot(c.Ledger, c.Topology.Fingerprint())
	if err != nil {
		return topology.Topology{}, nil, nil, nil, err
	}
	backend := residency.NewSynthetic()
	if err = backend.Restore(c.Residency); err != nil {
		return topology.Topology{}, nil, nil, nil, err
	}
	if c.Policies != nil {
		if err = c.Policies.Validate(); err != nil {
			return topology.Topology{}, nil, nil, nil, fmt.Errorf("checkpoint policy set invalid: %w", err)
		}
	}
	return c.Topology, l, backend, c.Policies, nil
}

func canonicalCheckpoint(body checkpointBody) ([]byte, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, body.Ledger); err != nil {
		return nil, err
	}
	body.Ledger = append(json.RawMessage(nil), compact.Bytes()...)
	return json.Marshal(body)
}
