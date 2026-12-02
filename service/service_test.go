package service_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
)

func populatedService(t *testing.T, pages int) *service.Service {
	t.Helper()
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if pages == 0 {
		return s
	}
	r, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: uint64(pages) * 4096})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Pages) != pages {
		t.Fatalf("pages=%d want %d", len(r.Pages), pages)
	}
	return s
}

func addPage(t *testing.T, s *service.Service, requestID string) {
	t.Helper()
	if _, err := s.Allocate(placement.Request{RequestID: requestID, ProcessID: "p", MappingID: "m-" + requestID, Kind: topology.Base, Bytes: 4096}); err != nil {
		t.Fatal(err)
	}
}

func truncateFile(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) < 2 {
		t.Fatalf("file %s too small to truncate", path)
	}
	if err := os.WriteFile(path, b[:len(b)/2], 0644); err != nil {
		t.Fatal(err)
	}
}

func tamperChecksum(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	m["checksum"] = "00"
	bad, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bad, 0644); err != nil {
		t.Fatal(err)
	}
}

func TestRouterEndToEnd(t *testing.T) {
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	r := service.NewRouter()
	load := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: topRaw})
	if !load.OK {
		t.Fatal(load.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	a := placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}
	if got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &a}); !got.OK {
		t.Fatal(got.Error)
	}
	if got := r.Handle(service.Request{ID: "4", Op: "verify", ProcessID: "p"}); !got.OK {
		t.Fatal(got.Error)
	}
}

// With only one generation published there is nothing to fall back to, so a
// tampered current generation must still be refused.
func TestCheckpointRejectsTamper(t *testing.T) {
	s := testkit.Service()
	dir := filepath.Join(t.TempDir(), "store")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	tamperChecksum(t, filepath.Join(dir, "current.json"))
	if _, err := service.Reopen(dir); err == nil {
		t.Fatal("expected checksum failure")
	}
}

func TestCheckpointStoreHoldsTwoGenerations(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"current.json": true, "manifest.json": true}
	got := map[string]bool{}
	for _, e := range entries {
		got[e.Name()] = true
	}
	if len(got) != len(want) {
		t.Fatalf("first publish created %v, want %v", got, want)
	}
	for name := range want {
		if !got[name] {
			t.Fatalf("missing %s after first publish", name)
		}
	}

	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "previous.json")); err != nil {
		t.Fatalf("previous generation not retained: %v", err)
	}
	info, err := service.CheckpointInfo(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Current.Valid || info.Previous == nil || !info.Previous.Valid {
		t.Fatalf("both generations should validate, info=%+v", info)
	}
	if info.Current.LedgerGeneration <= info.Previous.LedgerGeneration {
		t.Fatalf("current generation %d not newer than previous %d", info.Current.LedgerGeneration, info.Previous.LedgerGeneration)
	}
}

func TestFallbackRecoversPreviousGeneration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	truncateFile(t, filepath.Join(dir, "current.json"))

	reopened, warning, err := service.ReopenWithWarning(dir)
	if err != nil {
		t.Fatalf("expected recovery from previous generation, got %v", err)
	}
	if warning == "" {
		t.Fatal("fallback must produce an explicit warning")
	}
	if !strings.Contains(warning, "current.json") || !strings.Contains(warning, "previous.json") {
		t.Fatalf("warning must name the failed and recovered generations, got %q", warning)
	}
	if pages := len(reopened.Ledger().AllPages()); pages != 1 {
		t.Fatalf("reopened state has %d pages, want the previous generation's 1", pages)
	}
	if report := reopened.Verify(""); !report.Healthy {
		t.Fatalf("recovered generation must verify cleanly: %+v", report.Issues)
	}

	// The plain wrapper must recover transparently as well.
	plain, err := service.Reopen(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain.Ledger().AllPages()) != 1 {
		t.Fatal("plain Reopen did not fall back")
	}
}

func TestFallbackUsesOneWholeGenerationNeverMixes(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 2)
	if _, err := s.PlanMigration(migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}); err != nil {
		t.Fatal(err)
	}
	// Generation 1: both pages reside on node 0.
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunMigration(migration.RunRequest{BatchID: "b", RetryFailures: true}); err != nil {
		t.Fatal(err)
	}
	for _, p := range s.Ledger().PagesForProcess("p") {
		if p.Node != 1 {
			t.Fatalf("test setup: page still on node %d", p.Node)
		}
	}
	// Generation 2: both pages reside on node 1.
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	tamperChecksum(t, filepath.Join(dir, "current.json"))

	reopened, _, err := service.ReopenWithWarning(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Every component must come from generation 1: ledger pages, residency
	// observations and verification must all agree on node 0.
	for _, p := range reopened.Ledger().PagesForProcess("p") {
		if p.Node != 0 {
			t.Fatalf("ledger page mixed from newer generation: node=%d", p.Node)
		}
	}
	for _, o := range reopened.Backend().Observe("") {
		if o.Node != 0 {
			t.Fatalf("residency observation mixed from newer generation: node=%d", o.Node)
		}
	}
	report := reopened.Verify("")
	if !report.Healthy {
		t.Fatalf("mixed-generation recovery would show drift: %+v", report.Issues)
	}
}

func TestBothGenerationsInvalidIsHardFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	truncateFile(t, filepath.Join(dir, "current.json"))
	tamperChecksum(t, filepath.Join(dir, "previous.json"))

	if _, err := service.Reopen(dir); err == nil {
		t.Fatal("reopen must fail when neither generation validates")
	} else if !strings.Contains(err.Error(), dir) {
		t.Fatalf("error should identify the store path, got %v", err)
	}
}

func TestRotationKeepsAtMostTwoGenerations(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "c")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		name := e.Name()
		if name != "current.json" && name != "previous.json" && name != "manifest.json" {
			t.Fatalf("unexpected file after rotation: %s", name)
		}
	}
	info, err := service.CheckpointInfo(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Current.LedgerGeneration <= info.Previous.LedgerGeneration {
		t.Fatalf("rotation did not retire the right generation: %+v", info)
	}
	// The oldest generation is gone: corrupting current must expose the
	// second generation (2 pages), not the first (1 page).
	truncateFile(t, filepath.Join(dir, "current.json"))
	reopened, _, err := service.ReopenWithWarning(dir)
	if err != nil {
		t.Fatal(err)
	}
	if pages := len(reopened.Ledger().AllPages()); pages != 2 {
		t.Fatalf("fallback exposed %d pages, want 2 from the retained previous generation", pages)
	}
}

func TestStagingLeftoversArePrunedButCommittedFilesAreKept(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	junk := filepath.Join(dir, ".staging-crashed.tmp")
	if err := os.WriteFile(junk, []byte("{not json"), 0644); err != nil {
		t.Fatal(err)
	}
	keep := filepath.Join(dir, "operator-notes.txt")
	if err := os.WriteFile(keep, []byte("do not delete"), 0644); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(junk); !os.IsNotExist(err) {
		t.Fatal("leftover staging file must be pruned")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("unrelated committed file must not be removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "current.json")); err != nil {
		t.Fatalf("current generation missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "previous.json")); err != nil {
		t.Fatalf("previous generation missing: %v", err)
	}
	if _, err := service.Reopen(dir); err != nil {
		t.Fatalf("reopen after staging cleanup failed: %v", err)
	}
}

func TestManifestProblemsFallBackToOnDiskOrder(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}

	t.Run("missing manifest", func(t *testing.T) {
		if err := os.Remove(filepath.Join(dir, "manifest.json")); err != nil {
			t.Fatal(err)
		}
		reopened, warning, err := service.ReopenWithWarning(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(warning, "manifest") {
			t.Fatalf("missing manifest must be warned about, got %q", warning)
		}
		if len(reopened.Ledger().AllPages()) != 2 {
			t.Fatal("default order should still select current.json")
		}
	})

	t.Run("garbled manifest", func(t *testing.T) {
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{garbled"), 0644); err != nil {
			t.Fatal(err)
		}
		if _, warning, err := service.ReopenWithWarning(dir); err != nil || !strings.Contains(warning, "manifest") {
			t.Fatalf("garbled manifest should warn and recover, err=%v warning=%q", err, warning)
		}
	})

	t.Run("manifest cannot point outside the store", func(t *testing.T) {
		evil := `{"version":1,"current":"../../etc/passwd","previous":"current.json"}`
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(evil), 0644); err != nil {
			t.Fatal(err)
		}
		reopened, warning, err := service.ReopenWithWarning(dir)
		if err != nil {
			t.Fatalf("escaping manifest must be ignored, got %v", err)
		}
		if !strings.Contains(warning, "manifest") {
			t.Fatalf("expected manifest warning, got %q", warning)
		}
		if len(reopened.Ledger().AllPages()) != 2 {
			t.Fatal("reopen should fall back to on-disk current.json")
		}
	})
}

func TestCheckpointInfoFlagsInvalidGeneration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	truncateFile(t, filepath.Join(dir, "current.json"))
	info, err := service.CheckpointInfo(dir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Current.Valid || info.Current.Error == "" {
		t.Fatalf("truncated current must be reported invalid, info=%+v", info.Current)
	}
	if info.Previous == nil || !info.Previous.Valid {
		t.Fatalf("previous must still be reported valid, info=%+v", info.Previous)
	}
}

func TestLegacySingleFileCheckpointMigrates(t *testing.T) {
	root := t.TempDir()
	// A generation file is self-contained: publish once into a store, then
	// lift current.json out as a legacy single-file checkpoint.
	src := filepath.Join(root, "src-store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(src); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(root, "legacy.json")
	b, err := os.ReadFile(filepath.Join(src, "current.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacy, b, 0644); err != nil {
		t.Fatal(err)
	}

	reopened, warning, err := service.ReopenWithWarning(legacy)
	if err != nil {
		t.Fatalf("legacy checkpoint should still open: %v", err)
	}
	if warning != "" {
		t.Fatalf("legacy reopen should not warn, got %q", warning)
	}
	if len(reopened.Ledger().AllPages()) != 1 {
		t.Fatal("legacy checkpoint contents lost")
	}

	// Publishing through the legacy path migrates it into the dual layout.
	addPage(t, reopened, "b")
	if err := reopened.Checkpoint(legacy); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(legacy)
	if err != nil || !info.IsDir() {
		t.Fatalf("legacy path should become a directory, info=%v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(legacy, "current.json")); err != nil {
		t.Fatalf("migrated current missing: %v", err)
	}
	if _, err := os.Stat(legacy + ".legacy-migrate"); !os.IsNotExist(err) {
		t.Fatal("migration scratch file must be cleaned up")
	}
	migrated, err := service.Reopen(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if len(migrated.Ledger().AllPages()) != 2 {
		t.Fatal("migrated store lost the new generation")
	}
	addPage(t, migrated, "c")
	if err := migrated.Checkpoint(legacy); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(legacy, "previous.json")); err != nil {
		t.Fatalf("migrated store should retain a previous generation: %v", err)
	}
}

func TestRouterReopenSurfacesFallbackWarning(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	s := populatedService(t, 1)
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	addPage(t, s, "b")
	if err := s.Checkpoint(dir); err != nil {
		t.Fatal(err)
	}
	truncateFile(t, filepath.Join(dir, "current.json"))

	r := service.NewRouter()
	resp := r.Handle(service.Request{ID: "1", Op: "reopen", Path: dir})
	if !resp.OK {
		t.Fatalf("fallback reopen should succeed through the router: %s", resp.Error)
	}
	result, ok := resp.Result.(map[string]any)
	if !ok {
		t.Fatalf("unexpected result type %T", resp.Result)
	}
	warning, _ := result["warning"].(string)
	if !strings.Contains(warning, "recovered from previous generation") {
		t.Fatalf("router response must carry the fallback warning, got %v", result["warning"])
	}
	store, ok := result["store"].(service.StoreInfo)
	if !ok || store.Path != dir {
		t.Fatalf("router response should describe the checkpoint store, got %v", result["store"])
	}
}
