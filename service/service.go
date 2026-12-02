package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"numaweft/ledger"
	"numaweft/migration"
	"numaweft/placement"
	"numaweft/residency"
	"numaweft/swap"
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
	swapper  *swap.Engine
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
	s.swapper = swap.New(s.Topology, s.ledger, s.backend)
}
func (s *Service) Topology() topology.Topology {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topo.Clone()
}
func (s *Service) Ledger() *ledger.Store         { return s.ledger }
func (s *Service) Backend() *residency.Synthetic { return s.backend }
func (s *Service) SwapEngine() *swap.Engine      { return s.swapper }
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

// SwapPages plans (if needed) and drives a coordinated two-process page
// exchange. It is idempotent by r.SwapID: repeating a completed swap returns
// the committed receipt and never exchanges the pair again.
func (s *Service) SwapPages(r swap.Request) (swap.Receipt, error) {
	return s.swapper.Apply(r)
}
func (s *Service) PlanSwap(r swap.Request) (swap.Receipt, error) {
	return s.swapper.Plan(r)
}
func (s *Service) RunSwap(r swap.RunRequest) (swap.Receipt, error) {
	return s.swapper.Run(r)
}
func (s *Service) SwapStatus(id string) (ledger.PageSwap, bool) {
	return s.swapper.Get(id)
}
func (s *Service) RollbackSwap(id string) (swap.Receipt, error) {
	return s.swapper.Rollback(id)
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
	Swap           *swap.Request          `json:"swap,omitempty"`
	SwapRun        *swap.RunRequest       `json:"run_swap,omitempty"`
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

	// Flat swap request aliases, accepted alongside the nested "swap" object so
	// callers can address swap_pages with the same flat style as other ops.
	SwapID         string            `json:"swap_id,omitempty"`
	SwapProcessA   string            `json:"process_a,omitempty"`
	SwapProcessB   string            `json:"process_b,omitempty"`
	SwapPageA      json.RawMessage   `json:"page_a,omitempty"`
	SwapPageB      json.RawMessage   `json:"page_b,omitempty"`
	SwapA          json.RawMessage   `json:"a,omitempty"`
	SwapB          json.RawMessage   `json:"b,omitempty"`
	SwapPage1      json.RawMessage   `json:"page1,omitempty"`
	SwapPage2      json.RawMessage   `json:"page2,omitempty"`
	SwapFirst      json.RawMessage   `json:"first,omitempty"`
	SwapSecond     json.RawMessage   `json:"second,omitempty"`
	SwapLeft       json.RawMessage   `json:"left,omitempty"`
	SwapRight      json.RawMessage   `json:"right,omitempty"`
	SwapFirstPage  json.RawMessage   `json:"first_page,omitempty"`
	SwapSecondPage json.RawMessage   `json:"second_page,omitempty"`
	SwapPages      []json.RawMessage `json:"pages,omitempty"`
	SwapPair       json.RawMessage   `json:"pair,omitempty"`
	SwapTempNode   *int              `json:"temp_node,omitempty"`
	SwapTemp       *int              `json:"temp,omitempty"`
	SwapRetry      *bool             `json:"retry_failures,omitempty"`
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
	case "swap_pages", "swap", "swap_page", "page_swap", "page_exchange", "exchange_pages", "exchange", "swap_pair":
		r, err := swapRequestFromQ(q)
		if err != nil {
			return nil, err
		}
		return s.SwapPages(r)
	case "plan_swap":
		r, err := swapRequestFromQ(q)
		if err != nil {
			return nil, err
		}
		return s.PlanSwap(r)
	case "run_swap":
		id := q.SwapID
		retry := true
		if q.SwapRun != nil {
			if q.SwapRun.SwapID != "" {
				id = q.SwapRun.SwapID
			}
			retry = q.SwapRun.RetryFailures
		}
		if q.SwapRetry != nil {
			retry = *q.SwapRetry
		}
		if id == "" {
			return nil, errors.New("swap_id is required")
		}
		return s.RunSwap(swap.RunRequest{SwapID: id, RetryFailures: retry})
	case "swap_status", "get_swap":
		if q.SwapID == "" {
			return nil, errors.New("swap_id is required")
		}
		sw, ok := s.SwapStatus(q.SwapID)
		if !ok {
			return nil, fmt.Errorf("unknown swap %q", q.SwapID)
		}
		return sw, nil
	case "rollback_swap":
		if q.SwapID == "" {
			return nil, errors.New("swap_id is required")
		}
		return s.RollbackSwap(q.SwapID)
	case "verify":
		return s.Verify(q.ProcessID), nil
	case "audit":
		a := s.ledger.Audit(s.Topology())
		issues := make([]map[string]any, 0, len(a.Issues))
		swapIssues := 0
		for _, iss := range a.Issues {
			issues = append(issues, map[string]any{
				"code": iss.Code, "entity": iss.Entity, "message": iss.Message, "repairable": iss.Repairable,
			})
			if strings.HasPrefix(iss.Code, "swap-") {
				swapIssues++
			}
		}
		return map[string]any{
			"generation":           a.Generation,
			"issues":               issues,
			"issue_count":          len(issues),
			"swap_issue_count":     swapIssues,
			"incomplete_batches":   a.IncompleteBatches,
			"expired_reservations": a.ExpiredReservations,
		}, nil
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
	swaps := []ledger.PageSwap{}
	for _, sw := range s.ledger.AllSwaps() {
		if processID == "" || sw.ProcessA == processID || sw.ProcessB == processID {
			swaps = append(swaps, sw)
		}
	}
	sort.Slice(swaps, func(i, j int) bool { return swaps[i].ID < swaps[j].ID })
	return map[string]any{"process": p, "pages": pages, "residency": observed, "swaps": swaps, "topology_epoch": s.Topology().Epoch, "ledger_generation": s.ledger.Generation}
}

// swapRequestFromQ builds a swap.Request from either the nested "swap" object
// or the flat alias fields on the request envelope.
func swapRequestFromQ(q Request) (swap.Request, error) {
	if q.Swap != nil {
		r := *q.Swap
		if r.SwapID == "" {
			r.SwapID = q.SwapID
		}
		if r.ProcessA == "" {
			r.ProcessA = q.SwapProcessA
		}
		if r.ProcessB == "" {
			r.ProcessB = q.SwapProcessB
		}
		if r.TempNode == nil {
			r.TempNode = q.SwapTempNode
		}
		if r.TempNode == nil {
			r.TempNode = q.SwapTemp
		}
		if q.SwapRetry != nil {
			r.RetryFailures = *q.SwapRetry
		}
		return r, nil
	}
	r := swap.Request{
		SwapID:        q.SwapID,
		ProcessA:      q.SwapProcessA,
		ProcessB:      q.SwapProcessB,
		TempNode:      q.SwapTempNode,
		RetryFailures: true,
	}
	if r.TempNode == nil {
		r.TempNode = q.SwapTemp
	}
	if q.SwapRetry != nil {
		r.RetryFailures = *q.SwapRetry
	}
	refs := []struct {
		raw json.RawMessage
		dst *swap.PageRef
	}{
		{q.SwapPageA, &r.PageA}, {q.SwapA, &r.PageA}, {q.SwapPage1, &r.PageA}, {q.SwapFirst, &r.PageA}, {q.SwapLeft, &r.PageA}, {q.SwapFirstPage, &r.PageA},
		{q.SwapPageB, &r.PageB}, {q.SwapB, &r.PageB}, {q.SwapPage2, &r.PageB}, {q.SwapSecond, &r.PageB}, {q.SwapRight, &r.PageB}, {q.SwapSecondPage, &r.PageB},
	}
	for _, ref := range refs {
		if len(ref.raw) == 0 || string(ref.raw) == "null" {
			continue
		}
		if err := json.Unmarshal(ref.raw, ref.dst); err != nil {
			return swap.Request{}, fmt.Errorf("invalid swap page reference: %w", err)
		}
	}
	if r.PageA.Empty() && len(q.SwapPages) > 0 {
		if err := json.Unmarshal(q.SwapPages[0], &r.PageA); err != nil {
			return swap.Request{}, fmt.Errorf("invalid pages[0] reference: %w", err)
		}
	}
	if r.PageB.Empty() && len(q.SwapPages) > 1 {
		if err := json.Unmarshal(q.SwapPages[1], &r.PageB); err != nil {
			return swap.Request{}, fmt.Errorf("invalid pages[1] reference: %w", err)
		}
	}
	if (r.PageA.Empty() || r.PageB.Empty()) && len(q.SwapPair) > 0 && string(q.SwapPair) != "null" {
		var pair swap.Request
		if err := json.Unmarshal(q.SwapPair, &pair); err != nil {
			return swap.Request{}, fmt.Errorf("invalid pair: %w", err)
		}
		if r.PageA.Empty() {
			r.PageA = pair.PageA
		}
		if r.PageB.Empty() {
			r.PageB = pair.PageB
		}
	}
	return r, nil
}
