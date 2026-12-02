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
	"numaweft/residency"
	"numaweft/topology"
)

type checkpoint struct {
	Version   int                `json:"version"`
	CreatedAt time.Time          `json:"created_at"`
	Topology  topology.Topology  `json:"topology"`
	Ledger    json.RawMessage    `json:"ledger"`
	Residency residency.Snapshot `json:"residency"`
	Checksum  string             `json:"checksum"`
}
type checkpointBody struct {
	Topology  topology.Topology  `json:"topology"`
	Ledger    json.RawMessage    `json:"ledger"`
	Residency residency.Snapshot `json:"residency"`
}

func saveCheckpoint(path string, t topology.Topology, l *ledger.Store, b residency.Backend) error {
	raw, err := l.MarshalSnapshot(t.Fingerprint())
	if err != nil {
		return err
	}
	body := checkpointBody{Topology: t, Ledger: raw, Residency: b.Snapshot()}
	canonical, err := canonicalCheckpoint(body)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(canonical)
	c := checkpoint{Version: 1, CreatedAt: time.Now().UTC(), Topology: t, Ledger: raw, Residency: body.Residency, Checksum: hex.EncodeToString(sum[:])}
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
func loadCheckpoint(path string) (topology.Topology, *ledger.Store, *residency.Synthetic, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return topology.Topology{}, nil, nil, err
	}
	var c checkpoint
	if err = json.Unmarshal(b, &c); err != nil {
		return topology.Topology{}, nil, nil, err
	}
	if c.Version != 1 {
		return topology.Topology{}, nil, nil, fmt.Errorf("unsupported checkpoint version %d", c.Version)
	}
	body := checkpointBody{Topology: c.Topology, Ledger: c.Ledger, Residency: c.Residency}
	canonical, _ := canonicalCheckpoint(body)
	sum := sha256.Sum256(canonical)
	if hex.EncodeToString(sum[:]) != c.Checksum {
		return topology.Topology{}, nil, nil, errors.New("checkpoint checksum mismatch")
	}
	if err = c.Topology.Validate(); err != nil {
		return topology.Topology{}, nil, nil, err
	}
	l, err := ledger.UnmarshalSnapshot(c.Ledger, c.Topology.Fingerprint())
	if err != nil {
		return topology.Topology{}, nil, nil, err
	}
	backend := residency.NewSynthetic()
	if err = backend.Restore(c.Residency); err != nil {
		return topology.Topology{}, nil, nil, err
	}
	if err = validateRestoredState(l, backend); err != nil {
		return topology.Topology{}, nil, nil, err
	}
	return c.Topology, l, backend, nil
}

// validateRestoredState proves the restored backend cannot resurrect a page
// the ledger no longer knows, and that every live page still has backend
// residency at the expected node and generation.
func validateRestoredState(l *ledger.Store, b *residency.Synthetic) error {
	live := map[string]ledger.Page{}
	for _, p := range l.AllPages() {
		live[p.ID.String()] = p
	}
	observed := b.Observe("")
	seen := map[string]bool{}
	for _, o := range observed {
		key := o.Page.String()
		if seen[key] {
			return fmt.Errorf("restored backend contains duplicate page %s", key)
		}
		seen[key] = true
		p, ok := live[key]
		if !ok {
			if watermark := l.SlotGenerationAt(o.Page.Slot()); watermark > 0 {
				return fmt.Errorf("stale residency for %s: slot was released, watermark generation %d", key, watermark)
			}
			return fmt.Errorf("restored backend page %s has no ledger owner", key)
		}
		if o.Page.Generation != p.ID.Generation {
			return fmt.Errorf("restored generation mismatch for %s: backend=%d ledger=%d", key, o.Page.Generation, p.ID.Generation)
		}
		if o.Node != p.Node {
			return fmt.Errorf("restored node mismatch for %s: backend=%d ledger=%d", key, o.Node, p.Node)
		}
		if o.Kind != p.Kind || o.Bytes != p.Bytes {
			return fmt.Errorf("restored shape mismatch for %s", key)
		}
	}
	for key := range live {
		if !seen[key] {
			return fmt.Errorf("restored ledger page %s is missing backend residency", key)
		}
	}
	return nil
}

func canonicalCheckpoint(body checkpointBody) ([]byte, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, body.Ledger); err != nil {
		return nil, err
	}
	body.Ledger = append(json.RawMessage(nil), compact.Bytes()...)
	return json.Marshal(body)
}
