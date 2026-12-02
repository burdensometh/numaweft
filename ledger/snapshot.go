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

	"numaweft/topology"
)

type snapshotPayload struct {
	Generation uint64            `json:"generation"`
	ClockAt    time.Time         `json:"clock_at"`
	Processes  []Process         `json:"processes"`
	Mappings   []Mapping         `json:"mappings"`
	Pages      []Page            `json:"pages"`
	Quotes     []Quote           `json:"quotes"`
	Batches    []MigrationBatch  `json:"batches"`
	Receipts   map[string][]byte `json:"receipts"`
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
	p := snapshotPayload{Generation: s.Generation, ClockAt: s.Now().UTC(), Receipts: map[string][]byte{}}
	for _, v := range s.Processes {
		p.Processes = append(p.Processes, v)
	}
	for _, v := range s.Mappings {
		p.Mappings = append(p.Mappings, v)
	}
	for _, v := range s.Pages {
		p.Pages = append(p.Pages, v)
	}
	for _, v := range s.Quotes {
		p.Quotes = append(p.Quotes, v)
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
	sort.Slice(p.Quotes, func(i, j int) bool { return p.Quotes[i].ID < p.Quotes[j].ID })
	sort.Slice(p.Batches, func(i, j int) bool { return p.Batches[i].ID < p.Batches[j].ID })
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	e := Envelope{Version: 3, TopologyFingerprint: topologyFingerprint, CreatedAt: s.Now().UTC(), Payload: raw, Checksum: hex.EncodeToString(sum[:])}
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
	if probe.Version == 2 {
		return decodeV2(data, expectedTopology)
	}
	if probe.Version != 3 {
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
	if !p.ClockAt.IsZero() {
		// Restore the persisted clock so quote deadlines are judged against the
		// original timeline after a reopen, not against wall-clock now.
		clockAt := p.ClockAt.UTC()
		s.Now = func() time.Time { return clockAt }
	}
	for _, v := range p.Processes {
		s.Processes[v.ID] = v
	}
	for _, v := range p.Mappings {
		s.Mappings[v.ID] = v
	}
	for _, v := range p.Pages {
		s.Pages[v.ID.String()] = v
	}
	for _, v := range p.Quotes {
		s.Quotes[v.ID] = v
	}
	for _, v := range p.Batches {
		s.Batches[v.ID] = v
	}
	for k, v := range p.Receipts {
		s.Receipts[k] = v
	}
	// Apply the restored clock to any quotes whose stored deadline has passed.
	s.sweepExpiredLocked()
	return s
}

type v2Snapshot struct {
	Version             int             `json:"version"`
	TopologyFingerprint string          `json:"topology_fingerprint"`
	CreatedAt           time.Time       `json:"created_at"`
	Payload             json.RawMessage `json:"payload"`
	Checksum            string          `json:"checksum"`
}

// legacyV2Payload mirrors the pre-quote snapshot: reservations were deleted on
// expiry, so every surviving reservation was still an open (offered) quote.
type legacyV2Payload struct {
	Generation   uint64            `json:"generation"`
	Processes    []Process         `json:"processes"`
	Mappings     []Mapping         `json:"mappings"`
	Pages        []Page            `json:"pages"`
	Reservations []legacyQuoteV2   `json:"reservations"`
	Batches      []MigrationBatch  `json:"batches"`
	Receipts     map[string][]byte `json:"receipts"`
}
type legacyQuoteV2 struct {
	ID        string            `json:"id"`
	ProcessID string            `json:"process_id"`
	Node      int               `json:"node"`
	Kind      topology.PageKind `json:"kind"`
	Bytes     uint64            `json:"bytes"`
	ExpiresAt time.Time         `json:"expires_at"`
	Purpose   string            `json:"purpose"`
}

func decodeV2(data []byte, expected string) (*Store, error) {
	var env v2Snapshot
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, err
	}
	if env.TopologyFingerprint != expected {
		return nil, fmt.Errorf("topology fingerprint mismatch: snapshot=%s current=%s", env.TopologyFingerprint, expected)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, env.Payload); err != nil {
		return nil, fmt.Errorf("compact snapshot payload: %w", err)
	}
	sum := sha256.Sum256(compact.Bytes())
	if hex.EncodeToString(sum[:]) != env.Checksum {
		return nil, errors.New("snapshot checksum mismatch")
	}
	var p legacyV2Payload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return nil, err
	}
	s := New()
	s.Generation = p.Generation
	clockAt := env.CreatedAt.UTC()
	s.Now = func() time.Time { return clockAt }
	for _, v := range p.Processes {
		s.Processes[v.ID] = v
	}
	for _, v := range p.Mappings {
		s.Mappings[v.ID] = v
	}
	for _, v := range p.Pages {
		s.Pages[v.ID.String()] = v
	}
	for _, r := range p.Reservations {
		s.Quotes[r.ID] = Quote{ID: r.ID, ProcessID: r.ProcessID, Node: r.Node, Kind: r.Kind, Bytes: r.Bytes, ExpiresAt: r.ExpiresAt, Purpose: r.Purpose, State: QuoteOffered, CreatedAt: env.CreatedAt, UpdatedAt: env.CreatedAt}
	}
	for _, v := range p.Batches {
		s.Batches[v.ID] = v
	}
	for k, v := range p.Receipts {
		s.Receipts[k] = v
	}
	// Legacy reservations past their deadline become expired quotes rather
	// than silently holding capacity against the restored clock.
	s.sweepExpiredLocked()
	return s, nil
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
		s.Pages[k] = p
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
