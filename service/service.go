package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"

	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/rebind"
	"numaweft/residency"
	"numaweft/topology"
	"numaweft/verify"
)

type Service struct {
	mu       sync.RWMutex
	topo     topology.Topology
	ledger   *ledger.Store
	backend  *residency.Synthetic
	placer   *placement.Engine
	migrator *migration.Engine
	rebinder *rebind.Manager
}

func New(t topology.Topology) (*Service, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	s := &Service{topo: t, ledger: ledger.New(), backend: residency.NewSynthetic()}
	s.wire()
	return s, nil
}
func (s *Service) wire() {
	s.placer = placement.New(s.Topology, s.ledger, s.backend)
	s.migrator = migration.New(s.Topology, s.ledger, s.backend)
	s.rebinder = rebind.New(s.Topology, s.ledger, s.backend)
}
func (s *Service) Topology() topology.Topology {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topo.Clone()
}
func (s *Service) Ledger() *ledger.Store         { return s.ledger }
func (s *Service) Backend() *residency.Synthetic { return s.backend }
func (s *Service) RegisterProcess(p ledger.Process) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range p.AllowedNodes {
		n, ok := s.topo.Nodes[id]
		if !ok || !n.Online {
			return fmt.Errorf("allowed node %d is unavailable", id)
		}
	}
	for _, cpu := range p.CPUs {
		if _, ok := s.topo.CPUNode(cpu); !ok {
			return fmt.Errorf("cpu %d is absent from topology", cpu)
		}
	}
	return s.ledger.RegisterProcess(p)
}
func (s *Service) Allocate(r placement.Request) (placement.Receipt, error) {
	return s.placer.Allocate(r)
}
func (s *Service) PlanMigration(r migration.PlanRequest) (migration.PlanReceipt, error) {
	return s.migrator.Plan(r)
}
func (s *Service) RunMigration(r migration.RunRequest) (migration.RunReceipt, error) {
	return s.migrator.Run(r)
}
func (s *Service) Verify(processID string) verify.Report {
	return verify.Run(s.Topology(), s.ledger, s.backend, processID)
}

type RebindReceipt struct {
	Process       ledger.Process         `json:"process"`
	Batch         *ledger.MigrationBatch `json:"batch,omitempty"`
	MovableBytes  uint64                 `json:"movable_bytes"`
	StrandedBytes uint64                 `json:"stranded_bytes"`
}

func (s *Service) Rebind(processID string, nodes []int, batchID string) (RebindReceipt, error) {
	s.mu.Lock()
	for _, id := range nodes {
		n, ok := s.topo.Nodes[id]
		if !ok || !n.Online {
			s.mu.Unlock()
			return RebindReceipt{}, fmt.Errorf("target node %d unavailable", id)
		}
	}
	p, err := s.ledger.SetAllowedNodes(processID, nodes)
	s.mu.Unlock()
	if err != nil {
		return RebindReceipt{}, err
	}
	out := RebindReceipt{Process: p, StrandedBytes: p.StrandedBytes}
	for _, page := range s.ledger.PagesForProcess(processID) {
		if !ledger.ContainsInt(nodes, page.Node) && !page.Pinned {
			out.MovableBytes += page.Bytes
		}
	}
	if out.MovableBytes > 0 {
		if batchID == "" {
			return out, errors.New("batch_id is required when pages need migration")
		}
		plan, err := s.migrator.Plan(migration.PlanRequest{BatchID: batchID, ProcessID: processID, TargetNodes: nodes, IncludeCold: true, Reason: "allowed-node-rebind"})
		if err != nil {
			return out, err
		}
		out.Batch = &plan.Batch
	}
	return out, nil
}

func (s *Service) SetNodeOnline(id int, online bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.topo.SetOnline(id, online)
}

// BeginRebind previews an allowed-node tightening without changing the
// process policy. The returned transaction must be committed or cancelled.
func (s *Service) BeginRebind(r rebind.BeginRequest) (rebind.BeginReceipt, error) {
	return s.rebinder.Begin(r)
}

// CommitRebind moves all movable pages of a preview and only then publishes
// the new policy generation. It is safe to retry; moves are idempotent.
func (s *Service) CommitRebind(r rebind.CommitRequest) (rebind.CommitReceipt, error) {
	return s.rebinder.Commit(r)
}

// CancelRebind abandons an open rebind transaction.
func (s *Service) CancelRebind(transactionID string) (rebind.CancelReceipt, error) {
	return s.rebinder.Cancel(transactionID)
}

// RebindTransaction returns a stored rebind transaction by id.
func (s *Service) RebindTransaction(transactionID string) (ledger.RebindTransaction, bool) {
	return s.ledger.Rebind(transactionID)
}
func (s *Service) Checkpoint(path string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return saveCheckpoint(path, s.topo, s.ledger, s.backend)
}
func Reopen(path string) (*Service, error) {
	t, l, b, err := loadCheckpoint(path)
	if err != nil {
		return nil, err
	}
	s := &Service{topo: t, ledger: l, backend: b}
	s.wire()
	return s, nil
}

type Request struct {
	ID             string                 `json:"id"`
	Op             string                 `json:"op"`
	Topology       json.RawMessage        `json:"topology,omitempty"`
	Process        *ledger.Process        `json:"process,omitempty"`
	Allocation     *placement.Request     `json:"allocation,omitempty"`
	Plan           *migration.PlanRequest `json:"plan,omitempty"`
	Run            *migration.RunRequest  `json:"run,omitempty"`
	Rebind         *rebind.BeginRequest   `json:"rebind_request,omitempty"`
	TransactionID  string                 `json:"transaction_id,omitempty"`
	ProcessID      string                 `json:"process_id,omitempty"`
	AllowedNodes   []int                  `json:"allowed_nodes,omitempty"`
	BatchID        string                 `json:"batch_id,omitempty"`
	Page           *ledger.PageID         `json:"page,omitempty"`
	Pinned         *bool                  `json:"pinned,omitempty"`
	Hotness        *uint64                `json:"hotness,omitempty"`
	Node           int                    `json:"node,omitempty"`
	Online         *bool                  `json:"online,omitempty"`
	FailureOrdinal int                    `json:"failure_ordinal,omitempty"`
	FailureMessage string                 `json:"failure_message,omitempty"`
	Path           string                 `json:"path,omitempty"`
}
type Response struct {
	ID     string `json:"id,omitempty"`
	Op     string `json:"op"`
	OK     bool   `json:"ok"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

type Router struct {
	mu      sync.Mutex
	service *Service
}

func NewRouter() *Router            { return &Router{} }
func (r *Router) Service() *Service { r.mu.Lock(); defer r.mu.Unlock(); return r.service }
func (r *Router) Handle(q Request) Response {
	r.mu.Lock()
	defer r.mu.Unlock()
	resp := Response{ID: q.ID, Op: q.Op, OK: false}
	result, err := r.handle(q)
	if err != nil {
		resp.Error = err.Error()
		return resp
	}
	resp.OK = true
	resp.Result = result
	return resp
}
func (r *Router) handle(q Request) (any, error) {
	switch q.Op {
	case "load_topology":
		if len(q.Topology) == 0 {
			return nil, errors.New("topology is required")
		}
		t, err := topology.Decode(q.Topology)
		if err != nil {
			return nil, err
		}
		s, err := New(t)
		if err != nil {
			return nil, err
		}
		r.service = s
		return map[string]any{"fingerprint": t.Fingerprint(), "epoch": t.Epoch, "nodes": t.NodeIDs(false)}, nil
	case "reopen":
		if q.Path == "" {
			return nil, errors.New("path is required")
		}
		s, err := Reopen(q.Path)
		if err != nil {
			return nil, err
		}
		r.service = s
		return map[string]any{"fingerprint": s.Topology().Fingerprint(), "generation": s.ledger.Generation}, nil
	}
	if r.service == nil {
		return nil, errors.New("load_topology or reopen must be called first")
	}
	s := r.service
	switch q.Op {
	case "register_process":
		if q.Process == nil {
			return nil, errors.New("process is required")
		}
		return q.Process, s.RegisterProcess(*q.Process)
	case "allocate":
		if q.Allocation == nil {
			return nil, errors.New("allocation is required")
		}
		return s.Allocate(*q.Allocation)
	case "set_hotness":
		if q.Page == nil || q.Hotness == nil {
			return nil, errors.New("page and hotness are required")
		}
		return map[string]any{"page": q.Page.String(), "hotness": *q.Hotness}, s.ledger.SetHotness(*q.Page, *q.Hotness)
	case "set_pinned":
		if q.Page == nil || q.Pinned == nil {
			return nil, errors.New("page and pinned are required")
		}
		return map[string]any{"page": q.Page.String(), "pinned": *q.Pinned}, s.ledger.SetPinned(*q.Page, *q.Pinned)
	case "plan_migration":
		if q.Plan == nil {
			return nil, errors.New("plan is required")
		}
		return s.PlanMigration(*q.Plan)
	case "run_migration":
		if q.Run == nil {
			return nil, errors.New("run is required")
		}
		return s.RunMigration(*q.Run)
	case "rebind":
		return s.Rebind(q.ProcessID, q.AllowedNodes, q.BatchID)
	case "rebind_begin":
		if q.Rebind == nil {
			return nil, errors.New("rebind_request is required")
		}
		return s.BeginRebind(*q.Rebind)
	case "rebind_commit":
		if q.TransactionID == "" {
			return nil, errors.New("transaction_id is required")
		}
		return s.CommitRebind(rebind.CommitRequest{TransactionID: q.TransactionID})
	case "rebind_cancel":
		if q.TransactionID == "" {
			return nil, errors.New("transaction_id is required")
		}
		return s.CancelRebind(q.TransactionID)
	case "rebind_status":
		if q.TransactionID == "" {
			return nil, errors.New("transaction_id is required")
		}
		txn, ok := s.RebindTransaction(q.TransactionID)
		if !ok {
			return nil, fmt.Errorf("unknown rebind transaction %q", q.TransactionID)
		}
		return txn, nil
	case "verify":
		return s.Verify(q.ProcessID), nil
	case "inspect":
		return inspect(s, q.ProcessID), nil
	case "set_node_online":
		if q.Online == nil {
			return nil, errors.New("online is required")
		}
		return map[string]any{"node": q.Node, "online": *q.Online}, s.SetNodeOnline(q.Node, *q.Online)
	case "inject_move_failure":
		s.backend.InjectMoveFailure(q.FailureOrdinal, q.FailureMessage)
		return map[string]any{"ordinal": q.FailureOrdinal}, nil
	case "relocate_external":
		if q.Page == nil {
			return nil, errors.New("page is required")
		}
		return map[string]any{"page": q.Page.String(), "node": q.Node}, s.backend.RelocateExternally(*q.Page, q.Node)
	case "checkpoint":
		if q.Path == "" {
			return nil, errors.New("path is required")
		}
		if err := s.Checkpoint(q.Path); err != nil {
			return nil, err
		}
		info, _ := os.Stat(q.Path)
		return map[string]any{"path": q.Path, "bytes": info.Size(), "generation": s.ledger.Generation}, nil
	default:
		return nil, fmt.Errorf("unknown operation %q", q.Op)
	}
}

func inspect(s *Service, processID string) any {
	pages := s.ledger.PagesForProcess(processID)
	observed := s.backend.Observe(processID)
	sort.Slice(pages, func(i, j int) bool { return pages[i].ID.String() < pages[j].ID.String() })
	p, _ := s.ledger.Process(processID)
	rebinds := []ledger.RebindTransaction{}
	for _, txn := range s.ledger.AllRebindTransactions() {
		if processID == "" || txn.ProcessID == processID {
			rebinds = append(rebinds, txn)
		}
	}
	return map[string]any{"process": p, "pages": pages, "residency": observed, "rebind_transactions": rebinds, "topology_epoch": s.Topology().Epoch, "ledger_generation": s.ledger.Generation}
}
