package ledger

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type snapshotPayload struct {
	Generation     uint64            `json:"generation"`
	Processes      []Process         `json:"processes"`
	Mappings       []Mapping         `json:"mappings"`
	Pages          []Page            `json:"pages"`
	SlotGeneration map[string]uint64 `json:"slot_generation"`
	Reservations   []Reservation     `json:"reservations"`
	Batches        []MigrationBatch  `json:"batches"`
	Receipts       map[string][]byte `json:"receipts"`
}
type Envelope struct {
	Version             int             `json:"version"`
	TopologyFingerprint string          `json:"topology_fingerprint"`
	CreatedAt           time.Time       `json:"created_at"`
	Payload             json.RawMessage `json:"payload"`
	Checksum            string          `json:"checksum"`
}

func (s *Store) MarshalSnapshot(topologyFingerprint string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p := snapshotPayload{Generation: s.Generation, SlotGeneration: map[string]uint64{}, Receipts: map[string][]byte{}}
	for _, v := range s.Processes {
		p.Processes = append(p.Processes, v)
	}
	for _, v := range s.Mappings {
		p.Mappings = append(p.Mappings, v)
	}
	for _, v := range s.Pages {
		p.Pages = append(p.Pages, v)
	}
	for k, v := range s.SlotGeneration {
		p.SlotGeneration[k] = v
	}
	for _, v := range s.Reservations {
		p.Reservations = append(p.Reservations, v)
	}
	for _, v := range s.Batches {
		p.Batches = append(p.Batches, v)
	}
	for k, v := range s.Receipts {
		p.Receipts[k] = append([]byte(nil), v...)
	}
	sort.Slice(p.Processes, func(i, j int) bool { return p.Processes[i].ID < p.Processes[j].ID })
	sort.Slice(p.Mappings, func(i, j int) bool { return p.Mappings[i].ID < p.Mappings[j].ID })
	sort.Slice(p.Pages, func(i, j int) bool { return p.Pages[i].ID.String() < p.Pages[j].ID.String() })
	sort.Slice(p.Reservations, func(i, j int) bool { return p.Reservations[i].ID < p.Reservations[j].ID })
	sort.Slice(p.Batches, func(i, j int) bool { return p.Batches[i].ID < p.Batches[j].ID })
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	e := Envelope{Version: 2, TopologyFingerprint: topologyFingerprint, CreatedAt: s.Now().UTC(), Payload: raw, Checksum: hex.EncodeToString(sum[:])}
	return json.MarshalIndent(e, "", "  ")
}

func UnmarshalSnapshot(data []byte, expectedTopology string) (*Store, error) {
	var probe struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return nil, err
	}
	if probe.Version == 1 {
		return decodeV1(data, expectedTopology)
	}
	if probe.Version != 2 {
		return nil, fmt.Errorf("unsupported snapshot version %d", probe.Version)
	}
	var e Envelope
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, err
	}
	if e.TopologyFingerprint != expectedTopology {
		return nil, fmt.Errorf("topology fingerprint mismatch: snapshot=%s current=%s", e.TopologyFingerprint, expectedTopology)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, e.Payload); err != nil {
		return nil, fmt.Errorf("compact snapshot payload: %w", err)
	}
	sum := sha256.Sum256(compact.Bytes())
	if hex.EncodeToString(sum[:]) != e.Checksum {
		return nil, errors.New("snapshot checksum mismatch")
	}
	var p snapshotPayload
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return nil, err
	}
	return storeFromPayload(p), nil
}

func storeFromPayload(p snapshotPayload) *Store {
	s := New()
	s.Generation = p.Generation
	for _, v := range p.Processes {
		s.Processes[v.ID] = v
	}
	for _, v := range p.Mappings {
		s.Mappings[v.ID] = v
	}
	for _, v := range p.Pages {
		s.Pages[v.ID.String()] = v
	}
	if len(p.SlotGeneration) > 0 {
		for k, v := range p.SlotGeneration {
			s.SlotGeneration[k] = v
		}
	} else {
		// Snapshots written before slot watermarks existed: derive the
		// high-water mark from the surviving pages so released slots stay
		// distinguishable after reopen.
		for _, v := range p.Pages {
			slot := v.ID.Slot().String()
			if v.ID.Generation > s.SlotGeneration[slot] {
				s.SlotGeneration[slot] = v.ID.Generation
			}
		}
	}
	for _, v := range p.Reservations {
		s.Reservations[v.ID] = v
	}
	for _, v := range p.Batches {
		s.Batches[v.ID] = v
	}
	for k, v := range p.Receipts {
		s.Receipts[k] = v
	}
	return s
}

type v1Snapshot struct {
	Version             int                       `json:"version"`
	TopologyFingerprint string                    `json:"topology_fingerprint"`
	Generation          uint64                    `json:"generation"`
	Processes           map[string]Process        `json:"processes"`
	Mappings            map[string]Mapping        `json:"mappings"`
	Pages               map[string]Page           `json:"pages"`
	Batches             map[string]MigrationBatch `json:"batches"`
}

func decodeV1(data []byte, expected string) (*Store, error) {
	var v v1Snapshot
	if err := json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	if v.TopologyFingerprint != expected {
		return nil, errors.New("topology fingerprint mismatch")
	}
	s := New()
	s.Generation = v.Generation
	for k, p := range v.Processes {
		if p.PolicyGeneration == 0 {
			p.PolicyGeneration = 1
		}
		s.Processes[k] = p
	}
	for k, m := range v.Mappings {
		s.Mappings[k] = m
	}
	for k, p := range v.Pages {
		if p.Charge == 0 {
			p.Charge = p.Bytes
		}
		if p.ID.Generation == 0 {
			p.ID.Generation = 1
		}
		s.Pages[k] = p
		slot := p.ID.Slot().String()
		if p.ID.Generation > s.SlotGeneration[slot] {
			s.SlotGeneration[slot] = p.ID.Generation
		}
	}
	for k, b := range v.Batches {
		s.Batches[k] = b
	}
	return s, nil
}

func (s *Store) SaveAtomic(path, topologyFingerprint string) error {
	data, err := s.MarshalSnapshot(topologyFingerprint)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".numaweft-*.tmp")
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
	if err = tmp.Chmod(0644); err != nil {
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
func LoadFile(path, expected string) (*Store, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return UnmarshalSnapshot(b, expected)
}
