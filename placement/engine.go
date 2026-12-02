package placement

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

type Request struct {
	RequestID      string            `json:"request_id"`
	ProcessID      string            `json:"process_id"`
	MappingID      string            `json:"mapping_id"`
	Kind           topology.PageKind `json:"kind"`
	Bytes          uint64            `json:"bytes"`
	Pinned         bool              `json:"pinned"`
	PreferredNodes []int             `json:"preferred_nodes,omitempty"`
}
type Candidate struct {
	Node         int    `json:"node"`
	Tier         string `json:"tier"`
	Free         uint64 `json:"free"`
	DistanceCost uint64 `json:"distance_cost"`
	TierRank     int    `json:"tier_rank"`
	Score        uint64 `json:"score"`
	Rejected     string `json:"rejected,omitempty"`
}
type Receipt struct {
	RequestID    string            `json:"request_id"`
	ProcessID    string            `json:"process_id"`
	MappingID    string            `json:"mapping_id"`
	Node         int               `json:"node"`
	Tier         string            `json:"tier"`
	Kind         topology.PageKind `json:"kind"`
	Bytes        uint64            `json:"bytes"`
	PageSize     uint64            `json:"page_size"`
	Pages        []ledger.Page     `json:"pages"`
	DistanceCost uint64            `json:"distance_cost"`
	Charge       uint64            `json:"charge"`
	Candidates   []Candidate       `json:"candidates"`
	Replayed     bool              `json:"replayed"`
}

type Engine struct {
	Topology func() topology.Topology
	Ledger   *ledger.Store
	Backend  residency.Backend
	seq      atomic.Uint64
	Now      func() time.Time
}

func New(t func() topology.Topology, l *ledger.Store, b residency.Backend) *Engine {
	return &Engine{Topology: t, Ledger: l, Backend: b, Now: time.Now}
}

func (e *Engine) Allocate(r Request) (Receipt, error) {
	if r.RequestID == "" || r.ProcessID == "" || r.MappingID == "" {
		return Receipt{}, errors.New("request, process and mapping ids are required")
	}
	if old, ok := e.Ledger.Receipt("allocate/" + r.RequestID); ok {
		var out Receipt
		if err := decode(old, &out); err != nil {
			return Receipt{}, err
		}
		out.Replayed = true
		return out, nil
	}
	p, ok := e.Ledger.Process(r.ProcessID)
	if !ok {
		return Receipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	if p.State == ledger.ProcessStopped {
		return Receipt{}, errors.New("process is stopped")
	}
	if !r.Kind.Valid() {
		return Receipt{}, errors.New("invalid page kind")
	}
	t := e.Topology()
	candidates := e.rank(t, p, r)
	eligible := []Candidate{}
	for _, c := range candidates {
		if c.Rejected == "" {
			eligible = append(eligible, c)
		}
	}
	if len(eligible) == 0 {
		return Receipt{RequestID: r.RequestID, Candidates: candidates}, fmt.Errorf("no eligible NUMA node: %s", summarize(candidates))
	}
	chosen := eligible[0]
	node := t.Nodes[chosen.Node]
	pageSize := node.PageSize[r.Kind]
	if r.Bytes == 0 || r.Bytes%pageSize != 0 {
		return Receipt{}, fmt.Errorf("bytes %d must be a positive multiple of %d", r.Bytes, pageSize)
	}
	m := ledger.Mapping{ID: r.MappingID, ProcessID: r.ProcessID, Kind: r.Kind, Length: r.Bytes, PageSize: pageSize}
	if err := e.Ledger.CreateMapping(m); err != nil {
		return Receipt{}, err
	}
	reservationID := "alloc/" + r.RequestID
	res, err := e.Ledger.Reserve(ledger.Reservation{ID: reservationID, ProcessID: r.ProcessID, Node: chosen.Node, Kind: r.Kind, Bytes: r.Bytes, Purpose: "allocation"}, node.Capacity[r.Kind])
	if err != nil {
		return Receipt{}, err
	}
	_ = res
	pages := make([]ledger.Page, 0, r.Bytes/pageSize)
	observed := make([]residency.Observation, 0, cap(pages))
	for i := uint64(0); i < r.Bytes/pageSize; i++ {
		slot := ledger.SlotKey{ProcessID: r.ProcessID, MappingID: r.MappingID, Index: i}
		// A released-and-reallocated slot must come back with a strictly
		// higher generation so batches planned against the old page fail
		// their identity checks.
		gen := e.Ledger.SlotGenerationAt(slot) + 1
		if gen == 0 {
			gen = 1
		}
		id := ledger.PageID{ProcessID: r.ProcessID, MappingID: r.MappingID, Index: i, Generation: gen}
		page := ledger.Page{ID: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Pinned: r.Pinned}
		pages = append(pages, page)
		observed = append(observed, residency.Observation{Page: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Generation: gen})
	}
	if err := e.Backend.Materialize(observed); err != nil {
		e.Ledger.ReleaseReservation(reservationID)
		return Receipt{}, fmt.Errorf("materialize pages: %w", err)
	}
	pages, err = e.Ledger.CommitPages(reservationID, pages)
	if err != nil {
		return Receipt{}, err
	}
	out := Receipt{RequestID: r.RequestID, ProcessID: r.ProcessID, MappingID: r.MappingID, Node: chosen.Node, Tier: chosen.Tier, Kind: r.Kind, Bytes: r.Bytes, PageSize: pageSize, Pages: pages, DistanceCost: chosen.DistanceCost, Charge: r.Bytes, Candidates: candidates}
	raw, _ := encode(out)
	e.Ledger.PutReceipt("allocate/"+r.RequestID, raw)
	return out, nil
}

func (e *Engine) rank(t topology.Topology, p ledger.Process, r Request) []Candidate {
	sources := []int{}
	for _, cpu := range p.CPUs {
		if n, ok := t.CPUNode(cpu); ok && !ledger.ContainsInt(sources, n) {
			sources = append(sources, n)
		}
	}
	if len(sources) == 0 {
		sources = append(sources, p.AllowedNodes...)
	}
	allowed := p.AllowedNodes
	if len(r.PreferredNodes) > 0 {
		allowed = intersection(allowed, r.PreferredNodes)
	}
	out := []Candidate{}
	for _, id := range allowed {
		c := Candidate{Node: id, TierRank: 999}
		n, ok := t.Nodes[id]
		if !ok {
			c.Rejected = "unknown-node"
			out = append(out, c)
			continue
		}
		c.Tier = n.Tier
		if !n.Online {
			c.Rejected = "offline"
			out = append(out, c)
			continue
		}
		for i, tier := range p.PreferredTiers {
			if tier == n.Tier {
				c.TierRank = i
				break
			}
		}
		if len(p.PreferredTiers) == 0 {
			c.TierRank = 0
		}
		u := e.Ledger.Usage(id, r.Kind)
		if n.Capacity[r.Kind] >= u.Used+u.Reserved {
			c.Free = n.Capacity[r.Kind] - u.Used - u.Reserved
		}
		if c.Free < r.Bytes {
			c.Rejected = "capacity"
			out = append(out, c)
			continue
		}
		for _, src := range sources {
			d, ok := t.Distance(src, id)
			if !ok {
				c.Rejected = "distance"
				break
			}
			c.DistanceCost += uint64(d)
		}
		if c.Rejected == "" {
			c.Score = uint64(c.TierRank)*1_000_000_000 + c.DistanceCost*1_000_000 + (n.Capacity[r.Kind]-c.Free)/max(1, n.PageSize[r.Kind])
		}
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if (out[i].Rejected == "") != (out[j].Rejected == "") {
			return out[i].Rejected == ""
		}
		if out[i].Score != out[j].Score {
			return out[i].Score < out[j].Score
		}
		return out[i].Node < out[j].Node
	})
	return out
}
func intersection(a, b []int) []int {
	m := map[int]bool{}
	for _, v := range b {
		m[v] = true
	}
	out := []int{}
	for _, v := range a {
		if m[v] {
			out = append(out, v)
		}
	}
	return out
}
func summarize(c []Candidate) string {
	parts := []string{}
	for _, x := range c {
		parts = append(parts, fmt.Sprintf("node%d=%s", x.Node, x.Rejected))
	}
	return strings.Join(parts, ",")
}
func max(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
