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

// UpgradeBlock records a batch item that the upgrade could not carry forward
// because the target or source it needs is not described by the upgraded
// topology or the batch's frozen distance basis.
type UpgradeBlock struct {
	BatchID string `json:"batch_id"`
	Move    int    `json:"move"`
	Page    string `json:"page,omitempty"`
	Node    int    `json:"node"`
	Reason  string `json:"reason"`
}

// UpgradeReceipt reports a v1 -> v2 topology promotion. FrozenBatches lists the
// batches whose original distance basis was pinned so their remaining moves
// keep running against the distances that chose them.
type UpgradeReceipt struct {
	FromVersion     int            `json:"from_version"`
	ToVersion       int            `json:"to_version"`
	FromFingerprint string         `json:"from_fingerprint"`
	ToFingerprint   string         `json:"to_fingerprint"`
	FrozenBatches   []string       `json:"frozen_batches"`
	Blocked         []UpgradeBlock `json:"blocked,omitempty"`
	Nodes           []int          `json:"nodes"`
}

// UpgradeTopology promotes the live topology to the directional v2 model while
// preserving the ledger exactly as it stands. Completed moves keep their pages
// and charges untouched (nothing is re-created or re-billed), in-flight and
// not-yet-run batches have their original distance basis frozen so they
// continue against the distances that planned them, and only subsequently
// planned batches record the new directional distances.
//
// A move whose target or source is not described by the upgraded topology or
// the frozen basis cannot be guessed at; it is explicitly blocked rather than
// silently dropped or re-routed. An invalid target topology is rejected before
// any mutation, so a failed upgrade leaves the current service unchanged.
func (s *Service) UpgradeTopology(next topology.Topology) (UpgradeReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.topo
	if cur.Version >= 2 && !cur.Symmetric() {
		return UpgradeReceipt{}, errors.New("topology already carries directional distances")
	}
	// A v1 target document is normalized to the directional model first, so a
	// caller can pass either the legacy symmetric topology or a ready v2 one.
	next = next.Clone()
	if next.Version < 2 {
		if _, err := next.UpgradeDirectional(next.Epoch); err != nil {
			return UpgradeReceipt{}, err
		}
	}
	if next.Version != 2 {
		return UpgradeReceipt{}, fmt.Errorf("upgrade target topology must be version 2, got %d", next.Version)
	}
	if err := next.Validate(); err != nil {
		return UpgradeReceipt{}, err
	}

	updates := map[string]ledger.MigrationBatch{}
	frozen := []string{}
	blocked := []UpgradeBlock{}
	for _, b := range s.ledger.AllBatches() {
		if b.State == ledger.BatchCompleted || b.State == ledger.BatchCancelled || b.State == ledger.BatchFailed {
			// Terminal batches have no outstanding work to re-evaluate and are
			// never touched by the upgrade.
			continue
		}
		nb := b
		changed := false
		if nb.DistanceBasis == nil {
			// Freeze the distances the batch was actually planned under. This is
			// the pre-upgrade (symmetric v1) basis, never the new v2 matrix.
			nb.DistanceBasis = topology.CloneDistances(cur.Distances)
			nb.DistanceVersion = cur.Version
			frozen = append(frozen, b.ID)
			changed = true
		}
		p, haveProcess := s.ledger.Process(b.ProcessID)
		for i, m := range nb.Moves {
			// A completed move stays completed: its page, charge and receipt are
			// already recorded and are never touched again. A blocked move is
			// already terminal for this batch. Only outstanding work is
			// re-examined for validity under the upgraded topology.
			if m.Status == "done" || m.Status == "blocked" {
				continue
			}
			reason := ""
			if !next.HasNode(m.To) {
				reason = "target node not described by upgraded topology"
			} else if !next.Nodes[m.To].Online {
				reason = "target node offline in upgraded topology"
			} else if haveProcess && !ledger.ContainsInt(p.AllowedNodes, m.To) {
				reason = "target node no longer allowed"
			} else if _, ok := nb.DistanceBasis[m.From]; !ok {
				reason = "source node not described by batch distance basis"
			} else if _, ok := nb.DistanceBasis[m.From][m.To]; !ok {
				reason = "target node not described by batch distance basis"
			}
			if reason == "" {
				continue
			}
			m.Status = "blocked"
			m.Error = reason
			nb.Moves[i] = m
			// Only count bytes we have not already charged as blocked.
			nb.BlockedBytes += m.Bytes
			blocked = append(blocked, UpgradeBlock{BatchID: b.ID, Move: i, Page: m.Page.String(), Node: m.To, Reason: reason})
			changed = true
		}
		if changed {
			updates[b.ID] = nb
		}
	}
	if err := s.ledger.ApplyBatchUpdates(updates); err != nil {
		return UpgradeReceipt{}, err
	}
	// The promotion is itself an epoch bump; compute the receipt fingerprint
	// from the topology that will actually be live afterwards.
	next.Epoch = cur.Epoch + 1
	receipt := UpgradeReceipt{
		FromVersion:     cur.Version,
		ToVersion:       next.Version,
		FromFingerprint: cur.Fingerprint(),
		ToFingerprint:   next.Fingerprint(),
		FrozenBatches:   frozen,
		Blocked:         blocked,
		Nodes:           next.NodeIDs(false),
	}
	s.topo = next
	sort.Strings(receipt.FrozenBatches)
	return receipt, nil
}

// UpgradeCheckpoint loads a checkpoint, promotes its topology, and atomically
// rewrites the same path only once the upgraded state is fully valid. If any
// step fails the on-disk checkpoint is left untouched, so the original file
// still starts.
func UpgradeCheckpoint(path string, next topology.Topology) (*Service, UpgradeReceipt, error) {
	s, err := Reopen(path)
	if err != nil {
		return nil, UpgradeReceipt{}, err
	}
	receipt, err := s.UpgradeTopology(next)
	if err != nil {
		return nil, UpgradeReceipt{}, err
	}
	if err := s.Checkpoint(path); err != nil {
		return nil, UpgradeReceipt{}, err
	}
	return s, receipt, nil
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
	case "verify":
		return s.Verify(q.ProcessID), nil
	case "inspect":
		return inspect(s, q.ProcessID), nil
	case "set_node_online":
		if q.Online == nil {
			return nil, errors.New("online is required")
		}
		return map[string]any{"node": q.Node, "online": *q.Online}, s.SetNodeOnline(q.Node, *q.Online)
	case "upgrade_topology":
		return s.upgradeRequest(q)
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

func (s *Service) upgradeRequest(q Request) (any, error) {
	if len(q.Topology) == 0 {
		// Switch the version in place using the topology's own symmetric
		// distances. The internal primitive takes a target document, so build
		// one from the current topology: v1 symmetric values become the v2
		// directional basis (each direction keeps its recorded value).
		next := s.Topology()
		next.Version = 2
		return s.UpgradeTopology(next)
	}
	next, err := topology.Decode(q.Topology)
	if err != nil {
		return nil, err
	}
	return s.UpgradeTopology(next)
}

func inspect(s *Service, processID string) any {
	pages := s.ledger.PagesForProcess(processID)
	observed := s.backend.Observe(processID)
	sort.Slice(pages, func(i, j int) bool { return pages[i].ID.String() < pages[j].ID.String() })
	p, _ := s.ledger.Process(processID)
	return map[string]any{"process": p, "pages": pages, "residency": observed, "topology_epoch": s.Topology().Epoch, "ledger_generation": s.ledger.Generation}
}
