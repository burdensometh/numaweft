package service_test

import (
	"encoding/json"
	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/service"
	"numaweft/topology"
	"os"
	"path/filepath"
	"testing"
)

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

// TestReleasePagesLifecycle drives the free path through the router, including
// the active-batch guard and the post-release plan behavior.
func TestReleasePagesLifecycle(t *testing.T) {
	r := service.NewRouter()
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	a := placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4 * 4096}
	if got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &a}); !got.OK {
		t.Fatal(got.Error)
	}
	s := r.Service()
	pages := s.Ledger().PagesForProcess("p")
	if len(pages) != 4 {
		t.Fatalf("pages=%d", len(pages))
	}
	// A planned batch pins the first page's identity against release.
	plan := migration.PlanRequest{BatchID: "b", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}
	if got := r.Handle(service.Request{ID: "4", Op: "plan_migration", Plan: &plan}); !got.OK {
		t.Fatal(got.Error)
	}
	blocked := r.Handle(service.Request{ID: "5", Op: "release_pages", Pages: []ledger.PageID{pages[0].ID}})
	if blocked.OK {
		t.Fatal("expected active batch to block release")
	}
	// Cancelling the batch frees the hold; releasing two pages then shrinks the
	// index and any subsequent plan must not see them.
	batch, _ := s.Ledger().Batch("b")
	batch.State = ledger.BatchCancelled
	if err := s.Ledger().UpdateBatch(batch); err != nil {
		t.Fatal(err)
	}
	rel := r.Handle(service.Request{ID: "6", Op: "release_pages", Pages: []ledger.PageID{pages[0].ID, pages[1].ID}})
	if !rel.OK {
		t.Fatal(rel.Error)
	}
	if got := s.Ledger().PageCount("p"); got != 2 {
		t.Fatalf("page count after release=%d", got)
	}
	for _, q := range s.Ledger().HotPagesForProcess("p", 0) {
		if q.ID == pages[0].ID || q.ID == pages[1].ID {
			t.Fatalf("released page remains indexed: %s", q.ID.String())
		}
	}
	replan := migration.PlanRequest{BatchID: "b2", ProcessID: "p", TargetNodes: []int{1}, IncludeCold: true}
	got := r.Handle(service.Request{ID: "7", Op: "plan_migration", Plan: &replan})
	if !got.OK {
		t.Fatal(got.Error)
	}
	receipt, ok := got.Result.(migration.PlanReceipt)
	if !ok {
		t.Fatalf("unexpected result type %T", got.Result)
	}
	if receipt.Considered != 2 || len(receipt.Batch.Moves) != 2 {
		t.Fatalf("plan after release: considered=%d moves=%d", receipt.Considered, len(receipt.Batch.Moves))
	}
}

func TestCheckpointRejectsTamper(t *testing.T) {
	s := testkit.Service()
	path := filepath.Join(t.TempDir(), "c.json")
	if err := s.Checkpoint(path); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	m["checksum"] = "00"
	b, _ = json.Marshal(m)
	if err = os.WriteFile(path, b, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reopen(path); err == nil {
		t.Fatal("expected checksum failure")
	}
}
