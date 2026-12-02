package migration

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

type PlanRequest struct {
	BatchID        string `json:"batch_id"`
	ProcessID      string `json:"process_id"`
	TargetNodes    []int  `json:"target_nodes,omitempty"`
	MinimumHotness uint64 `json:"minimum_hotness,omitempty"`
	IncludeCold    bool   `json:"include_cold,omitempty"`
	Reason         string `json:"reason,omitempty"`
}
type PlanReceipt struct {
	Batch         ledger.MigrationBatch `json:"batch"`
	Considered    int                   `json:"considered"`
	AlreadyPlaced int                   `json:"already_placed"`
	Pinned        int                   `json:"pinned"`
	NoCapacity    int                   `json:"no_capacity"`
	Bytes         uint64                `json:"bytes"`
}
type RunRequest struct {
	BatchID       string `json:"batch_id"`
	MaxMoves      int    `json:"max_moves,omitempty"`
	RetryFailures bool   `json:"retry_failures,omitempty"`
}
type RunReceipt struct {
	Batch      ledger.MigrationBatch `json:"batch"`
	Attempted  int                   `json:"attempted"`
	Completed  int                   `json:"completed"`
	Retriable  int                   `json:"retriable"`
	Blocked    int                   `json:"blocked"`
	Conflicts  int                   `json:"conflicts"`
	MovedBytes uint64                `json:"moved_bytes"`
}

type Engine struct {
	mu       sync.Mutex
	Topology func() topology.Topology
	Ledger   *ledger.Store
	Backend  residency.Backend
}

func New(t func() topology.Topology, l *ledger.Store, b residency.Backend) *Engine {
	return &Engine{Topology: t, Ledger: l, Backend: b}
}

func (e *Engine) Plan(r PlanRequest) (PlanReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r.BatchID == "" || r.ProcessID == "" {
		return PlanReceipt{}, errors.New("batch and process ids are required")
	}
	if old, ok := e.Ledger.Batch(r.BatchID); ok {
		return PlanReceipt{Batch: old, Bytes: sumMoves(old.Moves)}, nil
	}
	p, ok := e.Ledger.Process(r.ProcessID)
	if !ok {
		return PlanReceipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	t := e.Topology()
	targets := r.TargetNodes
	if len(targets) == 0 {
		targets = p.AllowedNodes
	}
	for _, id := range targets {
		n, ok := t.Nodes[id]
		if !ok || !n.Online || !ledger.ContainsInt(p.AllowedNodes, id) {
			return PlanReceipt{}, fmt.Errorf("target node %d is unavailable or disallowed", id)
		}
	}
	pages := e.Ledger.PagesForProcess(r.ProcessID)
	sort.SliceStable(pages, func(i, j int) bool {
		if pages[i].Hotness != pages[j].Hotness {
			return pages[i].Hotness > pages[j].Hotness
		}
		return pages[i].ID.String() < pages[j].ID.String()
	})
	virtual := map[ledger.ChargeKey]uint64{}
	for _, id := range targets {
		for _, kind := range []topology.PageKind{topology.Base, topology.Huge} {
			u := e.Ledger.Usage(id, kind)
			virtual[ledger.ChargeKey{Node: id, Kind: kind}] = u.Used + u.Reserved
		}
	}
	receipt := PlanReceipt{}
	b := ledger.MigrationBatch{ID: r.BatchID, ProcessID: r.ProcessID, TopologyEpoch: t.Epoch, PolicyGeneration: p.PolicyGeneration, State: ledger.BatchPlanned}
	for _, page := range pages {
		receipt.Considered++
		if page.Hotness < r.MinimumHotness && !r.IncludeCold {
			continue
		}
		if ledger.ContainsInt(targets, page.Node) {
			receipt.AlreadyPlaced++
			continue
		}
		if page.Pinned {
			receipt.Pinned++
			b.BlockedBytes += page.Bytes
			continue
		}
		to, ok := chooseTarget(t, page, targets, virtual)
		if !ok {
			receipt.NoCapacity++
			continue
		}
		virtual[ledger.ChargeKey{Node: to, Kind: page.Kind}] += page.Bytes
		b.Moves = append(b.Moves, ledger.Move{Page: page.ID, From: page.Node, To: to, Bytes: page.Bytes, Status: "pending"})
		receipt.Bytes += page.Bytes
	}
	if len(b.Moves) == 0 && receipt.Pinned > 0 {
		b.State = ledger.BatchBlocked
	}
	if err := e.Ledger.PutBatch(b); err != nil {
		return PlanReceipt{}, err
	}
	b, _ = e.Ledger.Batch(b.ID)
	receipt.Batch = b
	return receipt, nil
}

func chooseTarget(t topology.Topology, p ledger.Page, targets []int, virtual map[ledger.ChargeKey]uint64) (int, bool) {
	best := 0
	bestCost := ^uint64(0)
	for _, id := range targets {
		n := t.Nodes[id]
		used := virtual[ledger.ChargeKey{Node: id, Kind: p.Kind}]
		if used+p.Bytes > n.Capacity[p.Kind] {
			continue
		}
		d, ok := t.Distance(p.Node, id)
		if !ok {
			continue
		}
		cost := uint64(d)*1_000_000 + used/max(1, n.PageSize[p.Kind])
		if cost < bestCost || (cost == bestCost && id < best) {
			best, bestCost = id, cost
		}
	}
	return best, bestCost != ^uint64(0)
}

func (e *Engine) Run(r RunRequest) (RunReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, ok := e.Ledger.Batch(r.BatchID)
	if !ok {
		return RunReceipt{}, fmt.Errorf("unknown batch %q", r.BatchID)
	}
	if b.State == ledger.BatchCompleted || b.State == ledger.BatchCancelled {
		return RunReceipt{Batch: b}, nil
	}
	p, ok := e.Ledger.Process(b.ProcessID)
	if !ok {
		return RunReceipt{}, errors.New("batch process no longer exists")
	}
	t := e.Topology()
	if p.PolicyGeneration != b.PolicyGeneration {
		return RunReceipt{}, fmt.Errorf("process policy changed from generation %d to %d; replan required", b.PolicyGeneration, p.PolicyGeneration)
	}
	limit := r.MaxMoves
	if limit <= 0 {
		limit = len(b.Moves)
	}
	out := RunReceipt{}
	for i := 0; i < len(b.Moves) && out.Attempted < limit; i++ {
		m := b.Moves[i]
		if m.Status == "done" || m.Status == "blocked" {
			continue
		}
		if m.Status == "retry" && !r.RetryFailures {
			continue
		}
		out.Attempted++
		page, exists := e.Ledger.Page(m.Page)
		if !exists {
			// The page was released. If its slot was reallocated, report the
			// new generation so the stale batch is visibly retired.
			watermark := e.Ledger.SlotGenerationAt(m.Page.Slot())
			msg := fmt.Sprintf("page %s was released", m.Page.String())
			if watermark > m.Page.Generation {
				msg = fmt.Sprintf("page generation conflict: %s was released and the slot is now at generation %d", m.Page.String(), watermark)
			}
			_ = e.Ledger.MarkMoveError(b.ID, i, msg, true)
			out.Blocked++
			out.Conflicts++
			continue
		}
		if page.ID.Generation != m.Page.Generation {
			_ = e.Ledger.MarkMoveError(b.ID, i, fmt.Sprintf("page generation conflict: move targets generation %d but live page is generation %d", m.Page.Generation, page.ID.Generation), true)
			out.Blocked++
			out.Conflicts++
			continue
		}
		if page.Node != m.From {
			_ = e.Ledger.MarkMoveError(b.ID, i, fmt.Sprintf("page source changed: move expects node %d but page is on node %d", m.From, page.Node), true)
			out.Blocked++
			out.Conflicts++
			continue
		}
		if page.Pinned {
			_ = e.Ledger.MarkMoveError(b.ID, i, "page is pinned", true)
			out.Blocked++
			continue
		}
		node, exists := t.Nodes[m.To]
		if !exists || !node.Online || !ledger.ContainsInt(p.AllowedNodes, m.To) {
			_ = e.Ledger.MarkMoveError(b.ID, i, "target node unavailable", true)
			out.Blocked++
			continue
		}
		op := fmt.Sprintf("%s/%d/%s", b.ID, i, m.Page.String())
		_, err := e.Backend.Move(residency.MoveRequest{OperationID: op, Page: m.Page, From: m.From, To: m.To, Bytes: m.Bytes})
		if err != nil {
			_ = e.Ledger.MarkMoveError(b.ID, i, err.Error(), false)
			out.Retriable++
			continue
		}
		if err := e.Ledger.CommitMove(b.ID, i, m.Page, m.To); err != nil {
			out.Retriable++
			continue
		}
		out.Completed++
		out.MovedBytes += m.Bytes
	}
	b, _ = e.Ledger.Batch(b.ID)
	b = reconcileState(b)
	if err := e.Ledger.UpdateBatch(b); err != nil {
		return out, err
	}
	out.Batch = b
	return out, nil
}

// reconcileState derives the batch state from every move so a blocked item
// stays visible even when sibling moves commit afterwards.
func reconcileState(b ledger.MigrationBatch) ledger.MigrationBatch {
	hasBlocked, hasPending := false, false
	for _, m := range b.Moves {
		switch m.Status {
		case "blocked":
			hasBlocked = true
		case "pending", "retry":
			hasPending = true
		}
	}
	switch {
	case hasBlocked:
		// Blocked items remain visible whether or not sibling moves are
		// still pending; they never hold back valid items on their own.
		b.State = ledger.BatchBlocked
	case hasPending:
		b.State = ledger.BatchRunning
	default:
		b.State = ledger.BatchCompleted
	}
	return b
}
func (e *Engine) Cancel(id string) (ledger.MigrationBatch, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, ok := e.Ledger.Batch(id)
	if !ok {
		return b, errors.New("batch not found")
	}
	if b.State == ledger.BatchCompleted {
		return b, errors.New("completed batch cannot be cancelled")
	}
	b.State = ledger.BatchCancelled
	if err := e.Ledger.UpdateBatch(b); err != nil {
		return b, err
	}
	b, _ = e.Ledger.Batch(id)
	return b, nil
}
func sumMoves(m []ledger.Move) (n uint64) {
	for _, x := range m {
		n += x.Bytes
	}
	return
}
func max(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
