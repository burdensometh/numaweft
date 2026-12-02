// Package rebind implements transactional allowed-node rebinding.
//
// A rebind transaction separates the policy decision from its publication:
// Begin computes a non-destructive preview against the current policy, Commit
// moves every movable page before publishing the new policy generation, and
// Cancel discards an open transaction. The process policy remains fully
// interpretable while a transaction is open, and pinned pages outside the
// target set survive commit as explicit exceptions.
package rebind

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

type BeginRequest struct {
	TransactionID string `json:"transaction_id"`
	ProcessID     string `json:"process_id"`
	TargetNodes   []int  `json:"target_nodes"`
	Reason        string `json:"reason,omitempty"`
}

type PageBytes struct {
	Page  ledger.PageID `json:"page"`
	Node  int           `json:"node"`
	Bytes uint64        `json:"bytes"`
}

type BeginReceipt struct {
	Transaction        ledger.RebindTransaction `json:"transaction"`
	Replayed           bool                     `json:"replayed"`
	Considered         int                      `json:"considered"`
	MovablePages       []PageBytes              `json:"movable_pages"`
	PinnedPages        []PageBytes              `json:"pinned_pages"`
	NoCapacityPages    []PageBytes              `json:"no_capacity_pages"`
	AlreadyPlaced      int                      `json:"already_placed"`
	MovableBytes       uint64                   `json:"movable_bytes"`
	PinnedBytes        uint64                   `json:"pinned_bytes"`
	NoCapacityBytes    uint64                   `json:"no_capacity_bytes"`
	AlreadyPlacedBytes uint64                   `json:"already_placed_bytes"`
	Ready              bool                     `json:"ready"`
}

type CommitRequest struct {
	TransactionID string `json:"transaction_id"`
}

type CommitReceipt struct {
	Transaction      ledger.RebindTransaction `json:"transaction"`
	Process          ledger.Process           `json:"process"`
	Replayed         bool                     `json:"replayed"`
	Completed        int                      `json:"completed"`
	MovedBytes       uint64                   `json:"moved_bytes"`
	PinnedExceptions []ledger.RebindException `json:"pinned_exceptions"`
	PublishedPolicy  uint64                   `json:"published_policy_generation"`
}

type CancelReceipt struct {
	Transaction ledger.RebindTransaction `json:"transaction"`
	Replayed    bool                     `json:"replayed"`
	MovedBytes  uint64                   `json:"moved_bytes"`
}

type Manager struct {
	mu       sync.Mutex
	Topology func() topology.Topology
	Ledger   *ledger.Store
	Backend  residency.Backend
}

func New(t func() topology.Topology, l *ledger.Store, b residency.Backend) *Manager {
	return &Manager{Topology: t, Ledger: l, Backend: b}
}

// Begin plans a rebind without touching the process policy. Repeating the
// same transaction id returns the stored preview instead of replanning.
func (m *Manager) Begin(r BeginRequest) (BeginReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r.TransactionID == "" || r.ProcessID == "" {
		return BeginReceipt{}, errors.New("transaction and process ids are required")
	}
	if len(r.TargetNodes) == 0 {
		return BeginReceipt{}, errors.New("target nodes are required")
	}
	if old, ok := m.Ledger.Rebind(r.TransactionID); ok {
		if old.State != ledger.RebindOpen {
			return BeginReceipt{}, fmt.Errorf("rebind transaction %q is %s; choose a new transaction id", r.TransactionID, old.State)
		}
		return m.beginReceipt(old, true), nil
	}
	p, ok := m.Ledger.Process(r.ProcessID)
	if !ok {
		return BeginReceipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	t := m.Topology()
	targets := ledger.SortedInts(r.TargetNodes)
	for _, id := range targets {
		n, ok := t.Nodes[id]
		if !ok || !n.Online {
			return BeginReceipt{}, fmt.Errorf("target node %d is unavailable", id)
		}
	}
	pages := m.Ledger.PagesForProcess(r.ProcessID)
	sort.SliceStable(pages, func(i, j int) bool {
		if pages[i].Hotness != pages[j].Hotness {
			return pages[i].Hotness > pages[j].Hotness
		}
		return pages[i].ID.String() < pages[j].ID.String()
	})
	// Virtual capacity tracks planned placement so later pages see the bytes
	// reserved by earlier ones, exactly like the migration planner.
	virtual := map[ledger.ChargeKey]uint64{}
	for _, id := range targets {
		for _, kind := range []topology.PageKind{topology.Base, topology.Huge} {
			u := m.Ledger.Usage(id, kind)
			virtual[ledger.ChargeKey{Node: id, Kind: kind}] = u.Used + u.Reserved
		}
	}
	txn := ledger.RebindTransaction{
		ID:               r.TransactionID,
		ProcessID:        r.ProcessID,
		TargetNodes:      targets,
		State:            ledger.RebindOpen,
		PolicyGeneration: p.PolicyGeneration,
		TopologyEpoch:    t.Epoch,
		Reason:           r.Reason,
	}
	receipt := BeginReceipt{}
	for _, page := range pages {
		receipt.Considered++
		if ledger.ContainsInt(targets, page.Node) {
			receipt.AlreadyPlaced++
			receipt.AlreadyPlacedBytes += page.Bytes
			txn.AlreadyPlacedBytes += page.Bytes
			txn.AlreadyPlacedCount++
			continue
		}
		entry := PageBytes{Page: page.ID, Node: page.Node, Bytes: page.Bytes}
		if page.Pinned {
			receipt.PinnedPages = append(receipt.PinnedPages, entry)
			receipt.PinnedBytes += page.Bytes
			txn.PinnedBytes += page.Bytes
			txn.Exceptions = append(txn.Exceptions, ledger.RebindException{Page: page.ID, Node: page.Node, Kind: page.Kind, Bytes: page.Bytes, Reason: ledger.RebindReasonPinned})
			continue
		}
		to, ok := chooseTarget(t, page, targets, virtual)
		if !ok {
			receipt.NoCapacityPages = append(receipt.NoCapacityPages, entry)
			receipt.NoCapacityBytes += page.Bytes
			txn.NoCapacityBytes += page.Bytes
			txn.Exceptions = append(txn.Exceptions, ledger.RebindException{Page: page.ID, Node: page.Node, Kind: page.Kind, Bytes: page.Bytes, Reason: ledger.RebindReasonNoCapacity})
			continue
		}
		virtual[ledger.ChargeKey{Node: to, Kind: page.Kind}] += page.Bytes
		txn.Moves = append(txn.Moves, ledger.RebindMove{Page: page.ID, From: page.Node, To: to, Kind: page.Kind, Bytes: page.Bytes, Status: "pending"})
		receipt.MovablePages = append(receipt.MovablePages, entry)
		receipt.MovableBytes += page.Bytes
		txn.MovableBytes += page.Bytes
	}
	if err := m.Ledger.PutRebindTransaction(txn); err != nil {
		return BeginReceipt{}, err
	}
	stored, _ := m.Ledger.Rebind(txn.ID)
	return m.beginReceipt(stored, false), nil
}

func (m *Manager) beginReceipt(txn ledger.RebindTransaction, replayed bool) BeginReceipt {
	out := BeginReceipt{
		Transaction:        txn,
		Replayed:           replayed,
		Ready:              txn.State == ledger.RebindOpen && txn.NoCapacityBytes == 0,
		AlreadyPlaced:      txn.AlreadyPlacedCount,
		AlreadyPlacedBytes: txn.AlreadyPlacedBytes,
	}
	for _, mv := range txn.Moves {
		out.MovablePages = append(out.MovablePages, PageBytes{Page: mv.Page, Node: mv.From, Bytes: mv.Bytes})
		out.MovableBytes += mv.Bytes
	}
	for _, ex := range txn.Exceptions {
		entry := PageBytes{Page: ex.Page, Node: ex.Node, Bytes: ex.Bytes}
		switch ex.Reason {
		case ledger.RebindReasonPinned:
			out.PinnedPages = append(out.PinnedPages, entry)
			out.PinnedBytes += ex.Bytes
		case ledger.RebindReasonNoCapacity:
			out.NoCapacityPages = append(out.NoCapacityPages, entry)
			out.NoCapacityBytes += ex.Bytes
		}
	}
	out.Considered = len(txn.Moves) + len(txn.Exceptions) + txn.AlreadyPlacedCount
	return out
}

// Commit executes every planned move and only then publishes the new policy
// generation. A failed check leaves the transaction open and the policy
// untouched; repeating the call resumes from the first unfinished move.
func (m *Manager) Commit(r CommitRequest) (CommitReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r.TransactionID == "" {
		return CommitReceipt{}, errors.New("transaction id is required")
	}
	txn, ok := m.Ledger.Rebind(r.TransactionID)
	if !ok {
		return CommitReceipt{}, fmt.Errorf("unknown rebind transaction %q", r.TransactionID)
	}
	if txn.State == ledger.RebindCommitted {
		p, _ := m.Ledger.Process(txn.ProcessID)
		return m.commitReceipt(txn, p, true), nil
	}
	if txn.State == ledger.RebindCancelled {
		return CommitReceipt{}, fmt.Errorf("rebind transaction %q was cancelled", r.TransactionID)
	}
	p, ok := m.Ledger.Process(txn.ProcessID)
	if !ok {
		return CommitReceipt{}, errors.New("rebind process no longer exists")
	}
	if p.PolicyGeneration != txn.PolicyGeneration {
		// Crash recovery: all moves may have landed and the policy been
		// published before the transaction state was persisted. If the live
		// policy already equals the target and every move is done, finalize
		// the transaction instead of stranding it.
		if m.recoverable(txn, p) {
			txn.State = ledger.RebindCommitted
			txn.PublishedGeneration = p.PolicyGeneration
			txn.CommittedAt = m.Ledger.Now().UTC()
			if err := m.Ledger.UpdateRebind(txn); err != nil {
				return CommitReceipt{}, err
			}
			stored, _ := m.Ledger.Rebind(txn.ID)
			return m.commitReceipt(stored, p, true), nil
		}
		return CommitReceipt{}, fmt.Errorf("process policy changed from generation %d to %d; cancel and preview again", txn.PolicyGeneration, p.PolicyGeneration)
	}
	if txn.NoCapacityBytes > 0 {
		return CommitReceipt{}, fmt.Errorf("rebind %q not committable: %d bytes across %d page(s) have no target capacity; cancel or free capacity and preview again", txn.ID, txn.NoCapacityBytes, countExceptions(txn, ledger.RebindReasonNoCapacity))
	}
	t := m.Topology()
	for i, mv := range txn.Moves {
		if mv.Status == "done" {
			continue
		}
		page, exists := m.Ledger.Page(mv.Page)
		if !exists || page.Node != mv.From || page.ID.Generation != mv.Page.Generation {
			_ = m.Ledger.MarkRebindMoveError(txn.ID, i, "page generation or source changed")
			return CommitReceipt{}, fmt.Errorf("page %s changed since preview; cancel and preview again", mv.Page.String())
		}
		if page.Pinned {
			_ = m.Ledger.MarkRebindMoveError(txn.ID, i, "page became pinned after preview")
			return CommitReceipt{}, fmt.Errorf("page %s is now pinned; cancel and preview again", mv.Page.String())
		}
		node, exists := t.Nodes[mv.To]
		if !exists || !node.Online {
			_ = m.Ledger.MarkRebindMoveError(txn.ID, i, "target node unavailable")
			return CommitReceipt{}, fmt.Errorf("target node %d is unavailable; cancel and preview again", mv.To)
		}
		opID := fmt.Sprintf("rebind/%s/%d/%s", txn.ID, i, mv.Page.String())
		if _, err := m.Backend.Move(residency.MoveRequest{OperationID: opID, Page: mv.Page, From: mv.From, To: mv.To, Bytes: mv.Bytes}); err != nil {
			_ = m.Ledger.MarkRebindMoveError(txn.ID, i, err.Error())
			return CommitReceipt{}, fmt.Errorf("move %s failed: %w", mv.Page.String(), err)
		}
		if err := m.Ledger.CommitRebindMove(txn.ID, i, mv.Page, mv.To); err != nil {
			return CommitReceipt{}, err
		}
	}
	// All movable pages are in place: publish the new generation atomically.
	updated, txn, err := m.Ledger.PublishRebindPolicy(txn.ID)
	if err != nil {
		return CommitReceipt{}, err
	}
	txn.State = ledger.RebindCommitted
	txn.CommittedAt = m.Ledger.Now().UTC()
	txn.PublishedGeneration = updated.PolicyGeneration
	if err := m.Ledger.UpdateRebind(txn); err != nil {
		return CommitReceipt{}, err
	}
	stored, _ := m.Ledger.Rebind(txn.ID)
	proc, _ := m.Ledger.Process(txn.ProcessID)
	return m.commitReceipt(stored, proc, false), nil
}

func (m *Manager) commitReceipt(txn ledger.RebindTransaction, p ledger.Process, replayed bool) CommitReceipt {
	out := CommitReceipt{Transaction: txn, Process: p, Replayed: replayed, MovedBytes: txn.MovedBytes, PublishedPolicy: txn.PublishedGeneration}
	for _, mv := range txn.Moves {
		if mv.Status == "done" {
			out.Completed++
		}
	}
	for _, ex := range txn.Exceptions {
		if ex.Reason == ledger.RebindReasonPinned {
			out.PinnedExceptions = append(out.PinnedExceptions, ex)
		}
	}
	return out
}

// Cancel abandons an open transaction. Already moved pages stay where they
// are under the still-active old policy; the receipt reports those bytes.
func (m *Manager) Cancel(txnID string) (CancelReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if txnID == "" {
		return CancelReceipt{}, errors.New("transaction id is required")
	}
	txn, ok := m.Ledger.Rebind(txnID)
	if !ok {
		return CancelReceipt{}, fmt.Errorf("unknown rebind transaction %q", txnID)
	}
	if txn.State == ledger.RebindCancelled {
		return CancelReceipt{Transaction: txn, Replayed: true, MovedBytes: txn.MovedBytes}, nil
	}
	if txn.State == ledger.RebindCommitted {
		return CancelReceipt{}, fmt.Errorf("committed rebind transaction %q cannot be cancelled", txnID)
	}
	txn.State = ledger.RebindCancelled
	if err := m.Ledger.UpdateRebind(txn); err != nil {
		return CancelReceipt{}, err
	}
	stored, _ := m.Ledger.Rebind(txnID)
	return CancelReceipt{Transaction: stored, MovedBytes: stored.MovedBytes}, nil
}

func countExceptions(txn ledger.RebindTransaction, reason string) int {
	n := 0
	for _, ex := range txn.Exceptions {
		if ex.Reason == reason {
			n++
		}
	}
	return n
}

// recoverable reports whether an open transaction whose policy generation no
// longer matches can be treated as already finished: the live policy must be
// exactly the target set and every planned move must be reflected by a page
// living on its target node.
func (m *Manager) recoverable(txn ledger.RebindTransaction, p ledger.Process) bool {
	if len(p.AllowedNodes) != len(txn.TargetNodes) {
		return false
	}
	for i, id := range txn.TargetNodes {
		if p.AllowedNodes[i] != id {
			return false
		}
	}
	for _, mv := range txn.Moves {
		page, ok := m.Ledger.Page(mv.Page)
		if !ok || page.Node != mv.To {
			return false
		}
	}
	return true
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

func max(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
