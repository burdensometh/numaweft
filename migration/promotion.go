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

// PromoteRequest asks to coalesce base pages of one mapping into huge pages.
// A candidate group must be a contiguous, huge-page-aligned run that resides
// entirely on one node and contains no pinned page. When a group is not
// eligible (missing neighbour, split across nodes, pinned member, no huge
// capacity) it is reported and the original base pages stay untouched and
// usable.
type PromoteRequest struct {
	GroupID    string `json:"group_id,omitempty"`
	ProcessID  string `json:"process_id"`
	MappingID  string `json:"mapping_id"`
	Node       *int   `json:"node,omitempty"`
	StartIndex *int64 `json:"start_index,omitempty"`
	DryRun     bool   `json:"dry_run,omitempty"`
}

// Promotion describes one candidate group and whether it was merged.
type Promotion struct {
	GroupID    string          `json:"group_id"`
	MappingID  string          `json:"mapping_id"`
	Node       int             `json:"node"`
	StartIndex uint64          `json:"start_index"`
	Page       ledger.PageID   `json:"page"`
	Members    []ledger.PageID `json:"members"`
	BaseBytes  uint64          `json:"base_bytes"`
	HugeBytes  uint64          `json:"huge_bytes"`
	Promoted   bool            `json:"promoted"`
	Existing   bool            `json:"existing,omitempty"`
	Reason     string          `json:"reason,omitempty"`
}

type PromoteReceipt struct {
	ProcessID  string      `json:"process_id"`
	MappingID  string      `json:"mapping_id"`
	Considered int         `json:"considered"`
	Promoted   int         `json:"promoted"`
	Ineligible int         `json:"ineligible"`
	Released   uint64      `json:"released_bytes"`
	Charged    uint64      `json:"charged_bytes"`
	Groups     []Promotion `json:"groups"`
	Skipped    []Promotion `json:"skipped,omitempty"`
}

// DemoteRequest splits a live promotion group back into its recorded base
// pages. The huge page may be pinned, in which case the split is refused and
// the original (huge) residency remains valid.
type DemoteRequest struct {
	GroupID string `json:"group_id"`
}

type DemoteReceipt struct {
	GroupID  string          `json:"group_id"`
	Page     ledger.PageID   `json:"page"`
	Restored []ledger.PageID `json:"restored"`
	Bytes    uint64          `json:"bytes"`
}

// PromotionEngine performs base-to-huge promotion and the reverse split. It
// serialises with the migration engine only through the ledger's own locks;
// the ledger commit is atomic and re-validates every precondition.
type PromotionEngine struct {
	mu      sync.Mutex
	Topo    func() topology.Topology
	Ledger  *ledger.Store
	Backend residency.Backend
}

func NewPromotionEngine(t func() topology.Topology, l *ledger.Store, b residency.Backend) *PromotionEngine {
	return &PromotionEngine{Topo: t, Ledger: l, Backend: b}
}

func (e *PromotionEngine) Promote(r PromoteRequest) (PromoteReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r.ProcessID == "" || r.MappingID == "" {
		return PromoteReceipt{}, errors.New("process and mapping ids are required")
	}
	replacer, ok := e.Backend.(residency.GroupReplacer)
	if !ok {
		return PromoteReceipt{}, errors.New("backend does not support atomic group replacement")
	}
	p, ok := e.Ledger.Process(r.ProcessID)
	if !ok {
		return PromoteReceipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	m, ok := e.Ledger.Mapping(r.MappingID)
	if !ok {
		return PromoteReceipt{}, fmt.Errorf("unknown mapping %q", r.MappingID)
	}
	if m.ProcessID != r.ProcessID {
		return PromoteReceipt{}, fmt.Errorf("mapping %q does not belong to process %q", r.MappingID, r.ProcessID)
	}
	if m.Kind != topology.Base || m.PageSize == 0 {
		return PromoteReceipt{}, fmt.Errorf("mapping %q is not an aligned base mapping", r.MappingID)
	}
	receipt := PromoteReceipt{ProcessID: r.ProcessID, MappingID: r.MappingID}
	byIndex := map[uint64]ledger.Page{}
	for _, page := range e.Ledger.PagesForProcess(r.ProcessID) {
		if page.ID.MappingID == r.MappingID {
			byIndex[page.ID.Index] = page
		}
	}
	t := e.Topo()
	// Existing groups are candidates too: a repeated promote for the same
	// mapping reports them as existing instead of failing or double-charging.
	existingByStart := map[uint64]ledger.Group{}
	for _, g := range e.Ledger.GroupsForProcess(r.ProcessID) {
		if g.MappingID == r.MappingID {
			existingByStart[g.Start] = g
		}
	}
	if len(byIndex) == 0 && len(existingByStart) == 0 {
		return receipt, nil
	}
	starts := e.candidateStarts(byIndex)
	for s := range existingByStart {
		if _, ok := byIndex[s]; !ok {
			starts = append(starts, s)
		}
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	if r.StartIndex != nil {
		if *r.StartIndex < 0 {
			return PromoteReceipt{}, errors.New("start_index cannot be negative")
		}
		starts = []uint64{uint64(*r.StartIndex)}
	}
	for _, start := range starts {
		if existing, ok := existingByStart[start]; ok {
			if r.Node != nil && existing.Node != *r.Node {
				continue
			}
			if r.StartIndex == nil && !e.alignedStart(existing.Node, start, m.PageSize) {
				continue
			}
			receipt.Considered++
			if r.GroupID != "" && r.GroupID != existing.ID {
				return PromoteReceipt{}, fmt.Errorf("group id %q does not match the existing group %q", r.GroupID, existing.ID)
			}
			receipt.Promoted++
			receipt.Released += existing.Bytes
			receipt.Charged += existing.Bytes
			receipt.Groups = append(receipt.Groups, Promotion{
				GroupID:    existing.ID,
				MappingID:  existing.MappingID,
				Node:       existing.Node,
				StartIndex: existing.Start,
				Page:       existing.Page,
				Members:    existing.Members,
				BaseBytes:  existing.Bytes,
				HugeBytes:  existing.Bytes,
				Promoted:   true,
				Existing:   true,
			})
			continue
		}
		first, ok := byIndex[start]
		if !ok {
			continue
		}
		if r.Node != nil && first.Node != *r.Node {
			continue
		}
		if r.StartIndex == nil && !e.alignedStart(first.Node, start, m.PageSize) {
			// Only huge-page-aligned offsets can ever form a group; other base
			// pages are simply not candidates rather than ineligible groups.
			continue
		}
		receipt.Considered++
		cand, skip := e.planGroup(r, p, m, t, byIndex, start)
		if skip != "" {
			receipt.Ineligible++
			cand.Reason = skip
			receipt.Skipped = append(receipt.Skipped, cand)
			continue
		}
		if r.DryRun {
			cand.Promoted = true
			receipt.Promoted++
			receipt.Released += cand.BaseBytes
			receipt.Charged += cand.HugeBytes
			receipt.Groups = append(receipt.Groups, cand)
			continue
		}
		huge, err := e.commit(r, cand, m, t, byIndex, replacer)
		if err != nil {
			return receipt, err
		}
		cand.Page = huge.ID
		cand.Promoted = true
		receipt.Promoted++
		receipt.Released += cand.BaseBytes
		receipt.Charged += cand.HugeBytes
		receipt.Groups = append(receipt.Groups, cand)
	}
	return receipt, nil
}

// candidateStarts returns every resident index that could begin an aligned
// huge-page run. Alignment is confirmed per node inside planGroup because huge
// page sizes differ between nodes.
func (e *PromotionEngine) candidateStarts(byIndex map[uint64]ledger.Page) []uint64 {
	starts := make([]uint64, 0, len(byIndex))
	for idx := range byIndex {
		starts = append(starts, idx)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	return starts
}

// alignedStart reports whether a base index sits on a huge-page boundary for
// the node that holds it. It needs the engine topology and the base page size,
// which it reads from the ledger mapping.
func (e *PromotionEngine) alignedStart(nodeID int, index uint64, basePageSize uint64) bool {
	node, ok := e.Topo().Nodes[nodeID]
	if !ok {
		return false
	}
	huge := node.PageSize[topology.Huge]
	return huge != 0 && (index*basePageSize)%huge == 0
}

// planGroup validates one candidate start and returns a populated Promotion or
// a human-readable skip reason. It never mutates state.
func (e *PromotionEngine) planGroup(r PromoteRequest, p ledger.Process, m ledger.Mapping, t topology.Topology, byIndex map[uint64]ledger.Page, start uint64) (Promotion, string) {
	first := byIndex[start]
	cand := Promotion{
		GroupID:    r.GroupID,
		MappingID:  m.ID,
		Node:       first.Node,
		StartIndex: start,
	}
	if cand.GroupID == "" {
		cand.GroupID = fmt.Sprintf("promote-%s-%d", m.ID, start)
	}
	node, ok := t.Nodes[first.Node]
	if !ok || !node.Online {
		return cand, "node-unavailable"
	}
	hugePageSize := node.PageSize[topology.Huge]
	if hugePageSize == 0 || hugePageSize%m.PageSize != 0 {
		return cand, "huge-page-unsupported"
	}
	if (start*m.PageSize)%hugePageSize != 0 {
		return cand, "not-huge-aligned"
	}
	count := hugePageSize / m.PageSize
	members := make([]ledger.PageID, 0, count)
	for i := uint64(0); i < count; i++ {
		page, ok := byIndex[start+i]
		if !ok {
			return cand, "incomplete-run"
		}
		if page.Node != first.Node {
			return cand, "split-across-nodes"
		}
		if page.Pinned {
			return cand, "pinned-member"
		}
		if page.Kind != topology.Base || page.Bytes != m.PageSize {
			return cand, "not-base-page"
		}
		members = append(members, page.ID)
	}
	if !ledger.ContainsInt(p.AllowedNodes, first.Node) {
		return cand, "node-not-allowed"
	}
	cand.Members = members
	cand.BaseBytes = hugePageSize
	cand.HugeBytes = hugePageSize
	return cand, ""
}

// commit applies the ledger promotion and then the backend replacement. If the
// backend refuses the atomic swap the ledger promotion is rolled back, so a
// failed promotion leaves exactly the original base residency in place.
func (e *PromotionEngine) commit(r PromoteRequest, cand Promotion, m ledger.Mapping, t topology.Topology, byIndex map[uint64]ledger.Page, replacer residency.GroupReplacer) (ledger.Page, error) {
	node := t.Nodes[cand.Node]
	hugeIndex := cand.StartIndex * m.PageSize / node.PageSize[topology.Huge]
	hotness := make([]uint64, 0, len(cand.Members))
	for _, id := range cand.Members {
		hotness = append(hotness, byIndex[id.Index].Hotness)
	}
	spec := ledger.PromoteSpec{
		GroupID:           cand.GroupID,
		ProcessID:         r.ProcessID,
		MappingID:         m.ID,
		Start:             cand.StartIndex,
		Members:           cand.Members,
		Node:              cand.Node,
		BasePageSize:      m.PageSize,
		HugePageSize:      node.PageSize[topology.Huge],
		HugeMappingID:     m.ID + "/huge",
		HugeMappingLength: m.Length / node.PageSize[topology.Huge] * node.PageSize[topology.Huge],
		HugeIndex:         hugeIndex,
		HugeCapacity:      node.Capacity[topology.Huge],
		Hotness:           hotness,
	}
	huge, group, err := e.Ledger.CommitPromote(spec)
	if err != nil {
		return ledger.Page{}, err
	}
	obs := []residency.Observation{{Page: huge.ID, Node: huge.Node, Kind: huge.Kind, Bytes: huge.Bytes, Generation: huge.ID.Generation}}
	if err := replacer.ReplaceGroup(cand.Members, obs); err != nil {
		if _, _, rerr := e.Ledger.CommitDemote(ledger.DemoteSpec{GroupID: group.ID, Expected: huge.ID, Preserve: true}, node.Capacity[topology.Base]); rerr != nil {
			return ledger.Page{}, fmt.Errorf("backend promotion failed (%v); ledger rollback also failed: %w", err, rerr)
		}
		return ledger.Page{}, fmt.Errorf("backend promotion failed: %w", err)
	}
	return huge, nil
}

func (e *PromotionEngine) Demote(r DemoteRequest) (DemoteReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r.GroupID == "" {
		return DemoteReceipt{}, errors.New("group id is required")
	}
	group, ok := e.Ledger.Group(r.GroupID)
	if !ok {
		return DemoteReceipt{}, fmt.Errorf("unknown group %q", r.GroupID)
	}
	t := e.Topo()
	node, ok := t.Nodes[group.Node]
	if !ok {
		return DemoteReceipt{}, fmt.Errorf("group node %d is absent from topology", group.Node)
	}
	replacer, ok := e.Backend.(residency.GroupReplacer)
	if !ok {
		return DemoteReceipt{}, errors.New("backend does not support atomic group replacement")
	}
	// Validate both sides against the backend before touching the ledger, so a
	// split the backend cannot honour leaves the huge page resident. The
	// backend's dry check is advisory; the ledger commit still re-validates.
	restored, pages, err := e.Ledger.CommitDemote(ledger.DemoteSpec{GroupID: group.ID, Expected: group.Page}, node.Capacity[topology.Base])
	if err != nil {
		return DemoteReceipt{}, err
	}
	obs := make([]residency.Observation, 0, len(pages))
	for _, p := range pages {
		obs = append(obs, residency.Observation{Page: p.ID, Node: p.Node, Kind: p.Kind, Bytes: p.Bytes, Generation: p.ID.Generation})
	}
	if err := replacer.ReplaceGroup([]ledger.PageID{group.Page}, obs); err != nil {
		// The backend refused the split; restore the ledger huge page and its
		// group so the operation is all-or-nothing and the group stays usable.
		if rerr := e.Ledger.RestoreGroup(restored, pages); rerr != nil {
			return DemoteReceipt{}, fmt.Errorf("backend demotion failed (%v); ledger rollback also failed: %w", err, rerr)
		}
		return DemoteReceipt{}, fmt.Errorf("backend demotion failed: %w", err)
	}
	out := DemoteReceipt{GroupID: group.ID, Page: group.Page, Bytes: group.Bytes}
	for _, p := range pages {
		out.Restored = append(out.Restored, p.ID)
	}
	_ = restored
	return out, nil
}
