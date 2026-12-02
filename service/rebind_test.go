package service_test

import (
	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/placement"
	"numaweft/rebind"
	"numaweft/service"
	"numaweft/topology"
	"testing"
)

func TestRebindTransactionServiceLifecycle(t *testing.T) {
	s := testkit.Service()
	if err := s.RegisterProcess(ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Allocate(placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 8192}); err != nil {
		t.Fatal(err)
	}
	begin, err := s.BeginRebind(rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}})
	if err != nil {
		t.Fatal(err)
	}
	if begin.MovableBytes != 8192 || !begin.Ready {
		t.Fatalf("begin=%+v", begin)
	}
	status, ok := s.RebindTransaction("tx1")
	if !ok || status.State != ledger.RebindOpen {
		t.Fatalf("status=%+v ok=%v", status, ok)
	}
	commit, err := s.CommitRebind(rebind.CommitRequest{TransactionID: "tx1"})
	if err != nil {
		t.Fatal(err)
	}
	if commit.Process.AllowedNodes[0] != 1 || commit.PublishedPolicy != 2 {
		t.Fatalf("commit=%+v", commit)
	}
}

func TestRebindTransactionRequestShapes(t *testing.T) {
	topRaw, err := topology.Encode(testkit.Topology())
	if err != nil {
		t.Fatal(err)
	}
	r := service.NewRouter()
	if got := r.Handle(service.Request{ID: "1", Op: "load_topology", Topology: topRaw}); !got.OK {
		t.Fatal(got.Error)
	}
	p := ledger.Process{ID: "p", CPUs: []int{0}, AllowedNodes: []int{0, 1}}
	if got := r.Handle(service.Request{ID: "2", Op: "register_process", Process: &p}); !got.OK {
		t.Fatal(got.Error)
	}
	alloc := placement.Request{RequestID: "a", ProcessID: "p", MappingID: "m", Kind: topology.Base, Bytes: 4096}
	if got := r.Handle(service.Request{ID: "3", Op: "allocate", Allocation: &alloc}); !got.OK {
		t.Fatal(got.Error)
	}
	beginReq := rebind.BeginRequest{TransactionID: "tx1", ProcessID: "p", TargetNodes: []int{1}}
	got := r.Handle(service.Request{ID: "4", Op: "rebind_begin", Rebind: &beginReq})
	if !got.OK {
		t.Fatal(got.Error)
	}
	got = r.Handle(service.Request{ID: "5", Op: "rebind_commit", TransactionID: "tx1"})
	if !got.OK {
		t.Fatal(got.Error)
	}
	got = r.Handle(service.Request{ID: "6", Op: "rebind_commit", TransactionID: "tx1"})
	if !got.OK {
		t.Fatalf("idempotent commit failed: %s", got.Error)
	}
	got = r.Handle(service.Request{ID: "7", Op: "rebind_status", TransactionID: "tx1"})
	if !got.OK {
		t.Fatal(got.Error)
	}
	// A second transaction can begin after the first reached a terminal state.
	begin2 := rebind.BeginRequest{TransactionID: "tx2", ProcessID: "p", TargetNodes: []int{1}}
	if got := r.Handle(service.Request{ID: "8", Op: "rebind_begin", Rebind: &begin2}); !got.OK {
		t.Fatal(got.Error)
	}
	if got := r.Handle(service.Request{ID: "9", Op: "rebind_cancel", TransactionID: "tx2"}); !got.OK {
		t.Fatal(got.Error)
	}
	if got := r.Handle(service.Request{ID: "10", Op: "rebind_cancel", TransactionID: "tx2"}); !got.OK {
		t.Fatalf("idempotent cancel failed: %s", got.Error)
	}
}
