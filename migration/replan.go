package migration

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"numaweft/ledger"
	"numaweft/topology"
)

// ReplanRequest asks the engine to re-plan the unfinished items of an existing
// batch against the current topology and process policy. Completed moves are
// never touched: they keep their stored receipt and their bytes stay in
// Batch.MovedBytes exactly once.
type ReplanRequest struct {
	BatchID     string `json:"batch_id"`
	ProcessID   string `json:"process_id,omitempty"`
	TargetNodes []int  `json:"target_nodes,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

// ReplanItem describes how a single stored move was treated by a replan.
type ReplanItem struct {
	Index     int    `json:"index"`
	Page      string `json:"page"`
	From      int    `json:"from"`
	OldTarget int    `json:"old_target,omitempty"`
	To        int    `json:"to"`
	Bytes     uint64 `json:"bytes"`
	// Outcome is one of: kept (completed move preserved), rerouted (a new
	// target was selected), reaffirmed (the existing target is still valid),
	// blocked (no permissible alternative exists).
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
}

type ReplanReceipt struct {
	Batch         ledger.MigrationBatch `json:"batch"`
	Reason        string                `json:"reason,omitempty"`
	Items         []ReplanItem          `json:"items"`
	Kept          int                   `json:"kept"`
	Rerouted      int                   `json:"rerouted"`
	Reaffirmed    int                   `json:"reaffirmed"`
	Blocked       int                   `json:"blocked"`
	KeptBytes     uint64                `json:"kept_bytes"`
	ReroutedBytes uint64                `json:"rerouted_bytes"`
	BlockedBytes  uint64                `json:"blocked_bytes"`
}

// Replan re-plans a batch while holding the engine lock. It is safe to call
// after target nodes went offline or disappeared from the topology.
func (e *Engine) Replan(r ReplanRequest) (ReplanReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.replanLocked(r)
}

func (e *Engine) replanLocked(r ReplanRequest) (ReplanReceipt, error) {
	if r.BatchID == "" {
		return ReplanReceipt{}, errors.New("batch id is required")
	}
	b, ok := e.Ledger.Batch(r.BatchID)
	if !ok {
		return ReplanReceipt{}, fmt.Errorf("unknown batch %q", r.BatchID)
	}
	if r.ProcessID != "" && r.ProcessID != b.ProcessID {
		return ReplanReceipt{}, fmt.Errorf("batch %q belongs to process %q, not %q", r.BatchID, b.ProcessID, r.ProcessID)
	}
	p, ok := e.Ledger.Process(b.ProcessID)
	if !ok {
		return ReplanReceipt{}, fmt.Errorf("batch process %q no longer exists", b.ProcessID)
	}
	t := e.Topology()
	out := ReplanReceipt{Reason: r.Reason, Items: []ReplanItem{}}

	// Terminal batches are already final: their receipts are the source of
	// truth and replanning is a no-op rather than a rewrite.
	if b.State == ledger.BatchCompleted || b.State == ledger.BatchCancelled {
		for i := range b.Moves {
			if b.Moves[i].Status == "done" {
				out.Kept++
				out.KeptBytes += b.Moves[i].Bytes
				out.Items = append(out.Items, ReplanItem{
					Index: i, Page: b.Moves[i].Page.String(),
					From: b.Moves[i].From, OldTarget: b.Moves[i].To, To: b.Moves[i].To,
					Bytes: b.Moves[i].Bytes, Outcome: "kept",
				})
			}
		}
		out.Batch = b
		out.BlockedBytes = b.BlockedBytes
		return out, nil
	}

	// The selection universe is the process's CURRENT allowed nodes unless the
	// caller narrows it explicitly. Explicit targets must still be usable and
	// policy-allowed; the default set is filtered per page so offline or
	// removed members simply cease to be candidates.
	targets := uniqueSortedInts(r.TargetNodes)
	explicit := len(r.TargetNodes) > 0
	if len(targets) == 0 {
		targets = uniqueSortedInts(p.AllowedNodes)
	}
	if len(targets) == 0 {
		return ReplanReceipt{}, errors.New("no allowed target nodes for process")
	}
	if explicit {
		for _, id := range targets {
			n, exists := t.Nodes[id]
			if !exists || !n.Online {
				return ReplanReceipt{}, fmt.Errorf("target node %d is unavailable", id)
			}
			if !ledger.ContainsInt(p.AllowedNodes, id) {
				return ReplanReceipt{}, fmt.Errorf("target node %d is disallowed for process %q", id, p.ID)
			}
		}
	}

	// Virtual capacity starts from committed usage plus reservations and is
	// extended with the replacement moves selected during this replan, so
	// page-kind capacity is enforced across all re-routed items. Done moves are
	// already reflected in ledger usage because CommitMove updated the pages.
	virtual := map[ledger.ChargeKey]uint64{}
	for _, id := range targets {
		for _, kind := range []topology.PageKind{topology.Base, topology.Huge} {
			u := e.Ledger.Usage(id, kind)
			virtual[ledger.ChargeKey{Node: id, Kind: kind}] = u.Used + u.Reserved
		}
	}

	// BlockedBytes also carries the bytes of pages that were declared blocked
	// at initial plan time (notably pinned pages without a move entry). Those
	// are not represented by a Move and must survive a replan; only the part
	// explainable by currently blocked moves is recomputed below.
	var oldBlockedMoveBytes uint64
	for _, m := range b.Moves {
		if m.Status == "blocked" {
			oldBlockedMoveBytes += m.Bytes
		}
	}
	pinnedCarry := b.BlockedBytes
	if pinnedCarry >= oldBlockedMoveBytes {
		pinnedCarry -= oldBlockedMoveBytes
	} else {
		pinnedCarry = 0
	}

	newMoves := make([]ledger.Move, len(b.Moves))
	var blockedMoveBytes, doneBytes uint64
	hasExecutable := false
	for i, m := range b.Moves {
		if m.Status == "done" {
			// Completed item: preserve the original receipt exactly.
			newMoves[i] = m
			doneBytes += m.Bytes
			out.Kept++
			out.KeptBytes += m.Bytes
			out.Items = append(out.Items, ReplanItem{
				Index: i, Page: m.Page.String(), From: m.From,
				OldTarget: m.To, To: m.To, Bytes: m.Bytes, Outcome: "kept",
			})
			continue
		}

		item := ReplanItem{Index: i, Page: m.Page.String(), From: m.From, OldTarget: m.To, Bytes: m.Bytes}
		page, exists := e.Ledger.Page(m.Page)
		if !exists || page.ID.Generation != m.Page.Generation {
			m.Status = "blocked"
			m.Error = "page generation or source changed; no longer eligible for replan"
			newMoves[i] = m
			blockedMoveBytes += m.Bytes
			out.Blocked++
			item.Outcome, item.Reason, item.To = "blocked", m.Error, m.To
			out.Items = append(out.Items, item)
			continue
		}
		item.From = page.Node
		item.Bytes = page.Bytes

		if page.Pinned {
			// Fixed pages are never moved by a replan; make the block explicit.
			m.From = page.Node
			m.Status = "blocked"
			m.Error = "page is pinned"
			newMoves[i] = m
			blockedMoveBytes += page.Bytes
			out.Blocked++
			item.Outcome, item.Reason, item.To = "blocked", m.Error, m.To
			out.Items = append(out.Items, item)
			continue
		}

		to, reasons, ok := chooseReplacement(t, page, targets, p.AllowedNodes, virtual)
		if !ok {
			m.From = page.Node
			m.Status = "blocked"
			m.Error = "no alternative node: " + strings.Join(reasons, "; ")
			newMoves[i] = m
			blockedMoveBytes += page.Bytes
			out.Blocked++
			item.Outcome, item.Reason, item.To = "blocked", m.Error, m.To
			out.Items = append(out.Items, item)
			continue
		}

		oldTarget := m.To
		m.Page = page.ID
		m.From = page.Node
		m.To = to
		m.Bytes = page.Bytes
		m.Status = "pending"
		m.Attempt = 0
		m.Error = ""
		newMoves[i] = m
		hasExecutable = true

		// A self-target means the page already resides on the best permissible
		// node; its bytes are already part of the virtual usage baseline.
		if to != page.Node {
			virtual[ledger.ChargeKey{Node: to, Kind: page.Kind}] += page.Bytes
		}
		item.To = to
		if to == oldTarget {
			out.Reaffirmed++
			item.Outcome = "reaffirmed"
		} else {
			out.Rerouted++
			out.ReroutedBytes += page.Bytes
			item.Outcome = "rerouted"
		}
		out.Items = append(out.Items, item)
	}

	b.Moves = newMoves
	// moved_bytes is the sum of preserved completed items only. Rebuilding
	// the plan never re-accumulates pending or rerouted bytes.
	b.MovedBytes = doneBytes
	b.BlockedBytes = blockedMoveBytes + pinnedCarry
	b.TopologyEpoch = t.Epoch
	b.PolicyGeneration = p.PolicyGeneration
	b.ReplanCount++
	allDone := len(b.Moves) > 0
	for _, m := range b.Moves {
		if m.Status != "done" {
			allDone = false
			break
		}
	}
	switch {
	case len(b.Moves) == 0:
		// Nothing to judge; keep the stored state.
	case allDone:
		b.State = ledger.BatchCompleted
	case hasExecutable:
		b.State = ledger.BatchPlanned
	default:
		b.State = ledger.BatchBlocked
	}
	if err := e.Ledger.UpdateBatch(b); err != nil {
		return ReplanReceipt{}, err
	}
	stored, _ := e.Ledger.Batch(b.ID)
	out.Batch = stored
	out.BlockedBytes = stored.BlockedBytes
	return out, nil
}

// chooseReplacement selects a destination for a page using the same cost model
// as initial planning: directed distance from the page's current node dominates
// the score, with per-node page-pressure as the tie-breaker. Unlike
// chooseTarget it enforces current online/allowed state and reports why each
// candidate was rejected so blocked pages carry an explicit reason.
func chooseReplacement(t topology.Topology, p ledger.Page, candidates, allowed []int, virtual map[ledger.ChargeKey]uint64) (int, []string, bool) {
	best := 0
	bestCost := ^uint64(0)
	reasons := []string{}
	for _, id := range candidates {
		n, exists := t.Nodes[id]
		if !exists {
			reasons = append(reasons, fmt.Sprintf("node%d removed from topology", id))
			continue
		}
		if !n.Online {
			reasons = append(reasons, fmt.Sprintf("node%d offline", id))
			continue
		}
		if !ledger.ContainsInt(allowed, id) {
			reasons = append(reasons, fmt.Sprintf("node%d not in current allowed nodes", id))
			continue
		}
		key := ledger.ChargeKey{Node: id, Kind: p.Kind}
		used := virtual[key]
		need := used + p.Bytes
		if id == p.Node {
			// The page's own bytes are already counted in the usage baseline.
			need = used
		}
		capacity := n.Capacity[p.Kind]
		if need > capacity {
			reasons = append(reasons, fmt.Sprintf("node%d %s capacity: need=%d capacity=%d", id, p.Kind, need, capacity))
			continue
		}
		d, ok := t.Distance(p.Node, id)
		if !ok {
			reasons = append(reasons, fmt.Sprintf("node%d missing directed distance from %d", id, p.Node))
			continue
		}
		cost := uint64(d)*1_000_000 + used/max(1, n.PageSize[p.Kind])
		if cost < bestCost || (cost == bestCost && id < best) {
			best, bestCost = id, cost
		}
	}
	if bestCost == ^uint64(0) {
		return 0, reasons, false
	}
	return best, reasons, true
}

func uniqueSortedInts(in []int) []int {
	seen := map[int]bool{}
	out := make([]int, 0, len(in))
	for _, v := range in {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Ints(out)
	return out
}
