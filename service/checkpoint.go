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
	"strings"
	"time"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
	"numaweft/verify"
)

// A checkpoint store keeps exactly two committed generations: the current one
// and the most recent valid previous one. Each generation is one
// self-contained file; components from different generations are never mixed.
const (
	currentGenName  = "current.json"
	previousGenName = "previous.json"
	manifestName    = "manifest.json"
	stagingPrefix   = ".staging-"
	legacySuffix    = ".legacy-migrate"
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

// checkpointManifest records which on-disk files are the committed
// generations. Only the fixed generation filenames may be referenced, so a
// tampered manifest can never point outside the checkpoint directory.
type checkpointManifest struct {
	Version   int       `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
	Current   string    `json:"current"`
	Previous  string    `json:"previous,omitempty"`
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
	if err := migrateLegacyCheckpoint(path); err != nil {
		return err
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		return err
	}
	pruneStaging(path)

	stage, err := writeStaging(path, data)
	if err != nil {
		return err
	}
	promoted := false
	defer func() {
		if !promoted {
			_ = os.Remove(stage)
		}
	}()

	// Publish gate: the new generation must pass the complete, indivisible
	// validation (checksum, topology, ledger, residency and cross-component
	// verification) before it can become current.
	if _, _, _, err = loadAndValidateGeneration(stage); err != nil {
		return fmt.Errorf("new checkpoint generation failed validation, publish aborted: %w", err)
	}

	curPath := filepath.Join(path, currentGenName)
	prevPath := filepath.Join(path, previousGenName)
	if _, err := os.Stat(curPath); err == nil {
		// Retire the current generation. rename(2) atomically replaces the
		// previous file, so the store never holds more than two generations
		// and no referenced file is deleted.
		if err := os.Rename(curPath, prevPath); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(stage, curPath); err != nil {
		return err
	}
	promoted = true

	m := checkpointManifest{Version: 1, UpdatedAt: time.Now().UTC(), Current: currentGenName}
	if _, err := os.Stat(prevPath); err == nil {
		m.Previous = previousGenName
	}
	if err := writeManifest(path, m); err != nil {
		return err
	}
	return syncDir(path)
}

// loadCheckpoint decodes one generation file and verifies its internal
// checksum and every component. It never combines data from multiple files.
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
	canonical, err := canonicalCheckpoint(body)
	if err != nil {
		return topology.Topology{}, nil, nil, fmt.Errorf("canonicalize checkpoint: %w", err)
	}
	sum := sha256.Sum256(canonical)
	if hex.EncodeToString(sum[:]) != c.Checksum {
		return topology.Topology{}, nil, nil, errors.New("checkpoint checksum mismatch")
	}
	if err = c.Topology.Validate(); err != nil {
		return topology.Topology{}, nil, nil, fmt.Errorf("topology validation failed: %w", err)
	}
	l, err := ledger.UnmarshalSnapshot(c.Ledger, c.Topology.Fingerprint())
	if err != nil {
		return topology.Topology{}, nil, nil, fmt.Errorf("ledger snapshot invalid: %w", err)
	}
	backend := residency.NewSynthetic()
	if err = backend.Restore(c.Residency); err != nil {
		return topology.Topology{}, nil, nil, fmt.Errorf("residency snapshot invalid: %w", err)
	}
	return c.Topology, l, backend, nil
}

// loadAndValidateGeneration decodes one whole generation and then runs the
// cross-component verification, ensuring topology, ledger and residency are
// mutually consistent before the generation may be used or published.
func loadAndValidateGeneration(path string) (topology.Topology, *ledger.Store, *residency.Synthetic, error) {
	t, l, b, err := loadCheckpoint(path)
	if err != nil {
		return topology.Topology{}, nil, nil, err
	}
	report := verify.Run(t, l, b, "")
	if !report.Healthy {
		return topology.Topology{}, nil, nil, fmt.Errorf("generation verification failed: %s", summarizeIssues(report.Issues))
	}
	return t, l, b, nil
}

func summarizeIssues(issues []verify.Issue) string {
	limit := 3
	if len(issues) < limit {
		limit = len(issues)
	}
	parts := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		parts = append(parts, issues[i].Code+": "+issues[i].Message)
	}
	if len(issues) > len(parts) {
		parts = append(parts, fmt.Sprintf("and %d more issue(s)", len(issues)-len(parts)))
	}
	return strings.Join(parts, "; ")
}

func canonicalCheckpoint(body checkpointBody) ([]byte, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, body.Ledger); err != nil {
		return nil, err
	}
	body.Ledger = append(json.RawMessage(nil), compact.Bytes()...)
	return json.Marshal(body)
}

// GenerationInfo describes one on-disk generation as observed during an
// inspection, including whether it currently validates.
type GenerationInfo struct {
	Role             string     `json:"role"`
	File             string     `json:"file"`
	Valid            bool       `json:"valid"`
	Error            string     `json:"error,omitempty"`
	LedgerGeneration uint64     `json:"ledger_generation,omitempty"`
	CreatedAt        *time.Time `json:"created_at,omitempty"`
}

// StoreInfo is the inspected state of a dual-generation checkpoint store.
type StoreInfo struct {
	Path       string             `json:"path"`
	Current    GenerationInfo     `json:"current"`
	Previous   *GenerationInfo    `json:"previous,omitempty"`
	Manifest   checkpointManifest `json:"manifest"`
	Warnings   []string           `json:"warnings,omitempty"`
	LegacyFile bool               `json:"legacy_file,omitempty"`
}

// CheckpointInfo inspects a checkpoint path without mutating it and reports
// which generations exist and whether each one validates.
func CheckpointInfo(path string) (StoreInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return StoreInfo{}, err
	}
	if !info.IsDir() {
		gi := GenerationInfo{Role: "current", File: filepath.Base(path)}
		_, l, _, verr := loadAndValidateGeneration(path)
		if verr != nil {
			gi.Error = verr.Error()
		} else {
			gi.Valid = true
			gi.LedgerGeneration = l.Generation
			created := generationCreatedAt(path)
			gi.CreatedAt = &created
		}
		return StoreInfo{Path: path, Current: gi, LegacyFile: true}, nil
	}
	store := StoreInfo{Path: path}
	m, merr := readManifest(filepath.Join(path, manifestName))
	if merr == nil {
		store.Manifest = m
	} else {
		store.Warnings = append(store.Warnings, fmt.Sprintf("checkpoint manifest unreadable (%v); using on-disk generation order", merr))
	}
	store.Current = inspectGeneration(path, currentGenName, "current")
	if _, err := os.Stat(filepath.Join(path, previousGenName)); err == nil {
		prev := inspectGeneration(path, previousGenName, "previous")
		store.Previous = &prev
	}
	return store, nil
}

func inspectGeneration(dir, name, role string) GenerationInfo {
	gi := GenerationInfo{Role: role, File: name}
	path := filepath.Join(dir, name)
	_, l, _, err := loadAndValidateGeneration(path)
	if err != nil {
		gi.Error = err.Error()
		return gi
	}
	gi.Valid = true
	gi.LedgerGeneration = l.Generation
	created := generationCreatedAt(path)
	gi.CreatedAt = &created
	return gi
}

func generationCreatedAt(path string) time.Time {
	b, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}
	}
	var head struct {
		CreatedAt time.Time `json:"created_at"`
	}
	_ = json.Unmarshal(b, &head)
	return head.CreatedAt
}

// Reopen opens a checkpoint store, falling back to the previous generation
// when the current one is truncated or fails validation. The returned
// warning is empty when the current generation was used directly.
func ReopenWithWarning(path string) (*Service, string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, "", err
	}
	if !info.IsDir() {
		// Legacy single-file checkpoint: no previous generation exists yet.
		t, l, b, err := loadAndValidateGeneration(path)
		if err != nil {
			return nil, "", err
		}
		s := &Service{topo: t, ledger: l, backend: b}
		s.wire()
		return s, "", nil
	}

	pruneStaging(path)

	var warnings []string
	manifestPath := filepath.Join(path, manifestName)
	m, merr := readManifest(manifestPath)
	if merr != nil {
		warnings = append(warnings, fmt.Sprintf("checkpoint manifest unreadable (%v); falling back to on-disk generation order", merr))
	}

	order := []string{currentGenName, previousGenName}
	if merr == nil {
		order = []string{m.Current}
		if m.Previous != "" && m.Previous != m.Current {
			order = append(order, m.Previous)
		}
	}

	var firstErr error
	for i, name := range order {
		if name != currentGenName && name != previousGenName {
			continue
		}
		t, l, b, err := loadAndValidateGeneration(filepath.Join(path, name))
		if err == nil {
			if i > 0 {
				warnings = append(warnings, fmt.Sprintf("checkpoint generation %q failed validation (%v); recovered from previous generation %q", order[0], firstErr, name))
			}
			s := &Service{topo: t, ledger: l, backend: b}
			s.wire()
			return s, strings.Join(warnings, "; "), nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr == nil {
		firstErr = errors.New("no checkpoint generation files found")
	}
	return nil, strings.Join(warnings, "; "), fmt.Errorf("no valid checkpoint generation in %s: %w", path, firstErr)
}

func readManifest(path string) (checkpointManifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return checkpointManifest{}, err
	}
	var m checkpointManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return checkpointManifest{}, err
	}
	if m.Current != currentGenName && m.Current != previousGenName {
		return checkpointManifest{}, fmt.Errorf("manifest references unknown current generation %q", m.Current)
	}
	if m.Previous != "" && m.Previous != currentGenName && m.Previous != previousGenName {
		return checkpointManifest{}, fmt.Errorf("manifest references unknown previous generation %q", m.Previous)
	}
	return m, nil
}

func writeManifest(dir string, m checkpointManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := writeStaging(dir, data)
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

// writeStaging creates a fully synced, not-yet-committed file inside dir and
// returns its path. The caller is responsible for promoting or removing it.
func writeStaging(dir string, data []byte) (string, error) {
	tmp, err := os.CreateTemp(dir, stagingPrefix+"*.tmp")
	if err != nil {
		return "", err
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
		return "", err
	}
	if err = tmp.Chmod(0644); err != nil {
		return "", err
	}
	if err = tmp.Sync(); err != nil {
		return "", err
	}
	if err = tmp.Close(); err != nil {
		return "", err
	}
	ok = true
	return name, nil
}

// pruneStaging removes only temporary, unreferenced files left behind by an
// interrupted publish. Committed generation files are never touched.
func pruneStaging(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasPrefix(e.Name(), stagingPrefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// migrateLegacyCheckpoint moves a pre-dual-generation single checkpoint file
// into the directory layout as the validated current generation. The original
// file is only removed after its contents have been validated and persisted
// inside the store.
func migrateLegacyCheckpoint(path string) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		return nil
	}
	if _, _, _, err := loadAndValidateGeneration(path); err != nil {
		return fmt.Errorf("legacy checkpoint at %s is invalid, refusing to migrate: %w", path, err)
	}
	sibling := path + legacySuffix
	if err := os.Rename(path, sibling); err != nil {
		return err
	}
	rollback := func(cause error) error {
		_ = os.RemoveAll(path)
		_ = os.Rename(sibling, path)
		return cause
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		return rollback(err)
	}
	data, err := os.ReadFile(sibling)
	if err != nil {
		return rollback(err)
	}
	stage, err := writeStaging(path, data)
	if err != nil {
		return rollback(err)
	}
	if err := os.Rename(stage, filepath.Join(path, currentGenName)); err != nil {
		return rollback(err)
	}
	if err := writeManifest(path, checkpointManifest{Version: 1, UpdatedAt: time.Now().UTC(), Current: currentGenName}); err != nil {
		return rollback(err)
	}
	if err := syncDir(path); err != nil {
		return rollback(err)
	}
	if err := os.Remove(sibling); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}
