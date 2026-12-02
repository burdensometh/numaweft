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

func TestRouterPromoteDemoteAndReopen(t *testing.T) {
	nodes := []topology.Node{
		{ID: 0, CPUs: []int{0}, Tier: "dram", Online: true, Capacity: map[topology.PageKind]uint64{topology.Base: 32 << 20, topology.Huge: 32 << 20}, PageSize: map[topology.PageKind]uint64{topology.Base: 4096, topology.Huge: 2 << 20}},
	}
	d := map[int]map[int]uint32{0: {0: 10}}
	top, err := topology.New(nodes, d)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := topology.Encode(top)
	r := service.NewRouter()
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: raw}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	a := placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 2 << 20}
	if got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &a}); !got.OK {
		t.Fatal(got.Error)
	}
	got := r.Handle(service.Request{ID: "4", Op: "promote", Promote: &migration.PromoteRequest{ProcessID: "p", MappingID: "m"}})
	if !got.OK {
		t.Fatal(got.Error)
	}
	if g := r.Handle(service.Request{ID: "5", Op: "groups", ProcessID: "p"}); !g.OK {
		t.Fatal(g.Error)
	}
	if v := r.Handle(service.Request{ID: "6", Op: "verify", ProcessID: "p"}); !v.OK {
		t.Fatal(v.Error)
	}
	path := filepath.Join(t.TempDir(), "state.json")
	if c := r.Handle(service.Request{ID: "7", Op: "checkpoint", Path: path}); !c.OK {
		t.Fatal(c.Error)
	}
	re := r.Handle(service.Request{ID: "8", Op: "reopen", Path: path})
	if !re.OK {
		t.Fatal(re.Error)
	}
	d2 := r.Handle(service.Request{ID: "9", Op: "demote", Demote: &migration.DemoteRequest{GroupID: "promote-m-0"}})
	if !d2.OK {
		t.Fatal(d2.Error)
	}
	if v := r.Handle(service.Request{ID: "10", Op: "verify", ProcessID: "p"}); !v.OK {
		t.Fatal(v.Error)
	}
}
