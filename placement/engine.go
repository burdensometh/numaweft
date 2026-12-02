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

// QuoteRequest asks the scheduler to confirm a node can set aside capacity for
// Bytes of Kind before any page is materialized. TTLSeconds bounds the offer;
// zero means the ledger default deadline.
type QuoteRequest struct {
	QuoteID        string            `json:"quote_id"`
	ProcessID      string            `json:"process_id"`
	Kind           topology.PageKind `json:"kind"`
	Bytes          uint64            `json:"bytes"`
	PreferredNodes []int             `json:"preferred_nodes,omitempty"`
	TTLSeconds     uint64            `json:"ttl_seconds,omitempty"`
	Purpose        string            `json:"purpose,omitempty"`
}

// QuoteReceipt is the scheduler's capacity offer. While State is offered and
// now < expires_at, no other allocation can borrow the held bytes.
type QuoteReceipt struct {
	QuoteID    string            `json:"quote_id"`
	ProcessID  string            `json:"process_id"`
	Node       int               `json:"node"`
	Tier       string            `json:"tier"`
	Kind       topology.PageKind `json:"kind"`
	Bytes      uint64            `json:"bytes"`
	PageSize   uint64            `json:"page_size"`
	State      ledger.QuoteState `json:"state"`
	ExpiresAt  time.Time         `json:"expires_at"`
	Candidates []Candidate       `json:"candidates"`
	Replayed   bool              `json:"replayed"`
}

// FulfillRequest converts an offered quote into real pages for a mapping.
type FulfillRequest struct {
	QuoteID   string `json:"quote_id"`
	ProcessID string `json:"process_id"`
	MappingID string `json:"mapping_id"`
	Pinned    bool   `json:"pinned,omitempty"`
}

// FulfillReceipt reports the pages committed against a quote. Replaying the
// same fulfillment request returns the stored receipt rather than new pages.
type FulfillReceipt struct {
	QuoteID   string            `json:"quote_id"`
	ProcessID string            `json:"process_id"`
	MappingID string            `json:"mapping_id"`
	Node      int               `json:"node"`
	Kind      topology.PageKind `json:"kind"`
	Bytes     uint64            `json:"bytes"`
	PageSize  uint64            `json:"page_size"`
	Pages     []ledger.Page     `json:"pages"`
	State     ledger.QuoteState `json:"state"`
	Replayed  bool              `json:"replayed"`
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
	quoteID := "alloc/" + r.RequestID
	if _, err := e.Ledger.CreateQuote(ledger.Quote{ID: quoteID, ProcessID: r.ProcessID, Node: chosen.Node, Kind: r.Kind, Bytes: r.Bytes, Purpose: "allocation"}, node.Capacity[r.Kind]); err != nil {
		return Receipt{}, err
	}
	pages := make([]ledger.Page, 0, r.Bytes/pageSize)
	observed := make([]residency.Observation, 0, cap(pages))
	for i := uint64(0); i < r.Bytes/pageSize; i++ {
		id := ledger.PageID{ProcessID: r.ProcessID, MappingID: r.MappingID, Index: i, Generation: 1}
		page := ledger.Page{ID: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Pinned: r.Pinned}
		pages = append(pages, page)
		observed = append(observed, residency.Observation{Page: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Generation: 1})
	}
	if err := e.Backend.Materialize(observed); err != nil {
		_, _ = e.Ledger.ReleaseQuote(quoteID)
		return Receipt{}, fmt.Errorf("materialize pages: %w", err)
	}
	committed, err := e.Ledger.FulfillQuote(quoteID, pages)
	if err != nil {
		return Receipt{}, err
	}
	pages = committed
	out := Receipt{RequestID: r.RequestID, ProcessID: r.ProcessID, MappingID: r.MappingID, Node: chosen.Node, Tier: chosen.Tier, Kind: r.Kind, Bytes: r.Bytes, PageSize: pageSize, Pages: pages, DistanceCost: chosen.DistanceCost, Charge: r.Bytes, Candidates: candidates}
	raw, _ := encode(out)
	e.Ledger.PutReceipt("allocate/"+r.RequestID, raw)
	return out, nil
}

// Quote performs the scheduler's admission decision without allocating: it
// ranks the eligible nodes and holds capacity on the chosen one under an
// offer that expires at the deadline. Replaying an existing quote id returns
// the stored offer instead of creating a second one.
func (e *Engine) Quote(r QuoteRequest) (QuoteReceipt, error) {
	if r.QuoteID == "" || r.ProcessID == "" {
		return QuoteReceipt{}, errors.New("quote and process ids are required")
	}
	if old, ok := e.Ledger.Quote(r.QuoteID); ok {
		effective := old.EffectiveState(e.Ledger.Now())
		if effective != ledger.QuoteOffered {
			return QuoteReceipt{}, fmt.Errorf("quote %q is %s and cannot be re-offered; issue a new quote id", r.QuoteID, effective)
		}
		t := e.Topology()
		n := t.Nodes[old.Node]
		return QuoteReceipt{QuoteID: old.ID, ProcessID: old.ProcessID, Node: old.Node, Tier: n.Tier, Kind: old.Kind, Bytes: old.Bytes, PageSize: n.PageSize[old.Kind], State: old.State, ExpiresAt: old.ExpiresAt, Replayed: true}, nil
	}
	p, ok := e.Ledger.Process(r.ProcessID)
	if !ok {
		return QuoteReceipt{}, fmt.Errorf("unknown process %q", r.ProcessID)
	}
	if p.State == ledger.ProcessStopped {
		return QuoteReceipt{}, errors.New("process is stopped")
	}
	if !r.Kind.Valid() {
		return QuoteReceipt{}, errors.New("invalid page kind")
	}
	t := e.Topology()
	allocReq := Request{ProcessID: r.ProcessID, Kind: r.Kind, Bytes: r.Bytes, PreferredNodes: r.PreferredNodes}
	candidates := e.rank(t, p, allocReq)
	eligible := []Candidate{}
	for _, c := range candidates {
		if c.Rejected == "" {
			eligible = append(eligible, c)
		}
	}
	if len(eligible) == 0 {
		return QuoteReceipt{QuoteID: r.QuoteID, Candidates: candidates}, fmt.Errorf("no eligible NUMA node: %s", summarize(candidates))
	}
	chosen := eligible[0]
	node := t.Nodes[chosen.Node]
	pageSize := node.PageSize[r.Kind]
	if r.Bytes == 0 || r.Bytes%pageSize != 0 {
		return QuoteReceipt{}, fmt.Errorf("bytes %d must be a positive multiple of %d", r.Bytes, pageSize)
	}
	q := ledger.Quote{ID: r.QuoteID, ProcessID: r.ProcessID, Node: chosen.Node, Kind: r.Kind, Bytes: r.Bytes, Purpose: r.Purpose}
	if r.TTLSeconds > 0 {
		q.ExpiresAt = e.Ledger.Now().UTC().Add(time.Duration(r.TTLSeconds) * time.Second)
	}
	stored, err := e.Ledger.CreateQuote(q, node.Capacity[r.Kind])
	if err != nil {
		return QuoteReceipt{}, err
	}
	return QuoteReceipt{QuoteID: stored.ID, ProcessID: stored.ProcessID, Node: stored.Node, Tier: chosen.Tier, Kind: stored.Kind, Bytes: stored.Bytes, PageSize: pageSize, State: stored.State, ExpiresAt: stored.ExpiresAt, Candidates: candidates}, nil
}

// FulfillQuote materializes pages against an offered quote exactly once. The
// quote must still be open (offered and unexpired); fulfilled, released and
// expired quotes are all rejected. Idempotency at the protocol level is keyed
// by quote id: a repeated request replays the stored fulfillment receipt.
func (e *Engine) FulfillQuote(r FulfillRequest) (FulfillReceipt, error) {
	if r.QuoteID == "" || r.ProcessID == "" || r.MappingID == "" {
		return FulfillReceipt{}, errors.New("quote, process and mapping ids are required")
	}
	if old, ok := e.Ledger.Receipt("fulfill/" + r.QuoteID); ok {
		var out FulfillReceipt
		if err := decode(old, &out); err != nil {
			return FulfillReceipt{}, err
		}
		out.Replayed = true
		return out, nil
	}
	q, ok := e.Ledger.Quote(r.QuoteID)
	if !ok {
		return FulfillReceipt{}, fmt.Errorf("unknown quote %q", r.QuoteID)
	}
	if q.ProcessID != r.ProcessID {
		return FulfillReceipt{}, fmt.Errorf("quote %q belongs to process %q, not %q", r.QuoteID, q.ProcessID, r.ProcessID)
	}
	t := e.Topology()
	node, ok := t.Nodes[q.Node]
	if !ok || !node.Online {
		return FulfillReceipt{}, fmt.Errorf("quote node %d is unavailable", q.Node)
	}
	pageSize := node.PageSize[q.Kind]
	m := ledger.Mapping{ID: r.MappingID, ProcessID: r.ProcessID, Kind: q.Kind, Length: q.Bytes, PageSize: pageSize}
	if err := e.Ledger.CreateMapping(m); err != nil {
		return FulfillReceipt{}, err
	}
	pages := make([]ledger.Page, 0, q.Bytes/pageSize)
	observed := make([]residency.Observation, 0, cap(pages))
	for i := uint64(0); i < q.Bytes/pageSize; i++ {
		id := ledger.PageID{ProcessID: r.ProcessID, MappingID: r.MappingID, Index: i, Generation: 1}
		page := ledger.Page{ID: id, Node: q.Node, Kind: q.Kind, Bytes: pageSize, Pinned: r.Pinned}
		pages = append(pages, page)
		observed = append(observed, residency.Observation{Page: id, Node: q.Node, Kind: q.Kind, Bytes: pageSize, Generation: 1})
	}
	if err := e.Backend.Materialize(observed); err != nil {
		return FulfillReceipt{}, fmt.Errorf("materialize pages: %w", err)
	}
	pages, err := e.Ledger.FulfillQuote(r.QuoteID, pages)
	if err != nil {
		return FulfillReceipt{}, err
	}
	stored, _ := e.Ledger.Quote(r.QuoteID)
	out := FulfillReceipt{QuoteID: r.QuoteID, ProcessID: r.ProcessID, MappingID: r.MappingID, Node: q.Node, Kind: q.Kind, Bytes: q.Bytes, PageSize: pageSize, Pages: pages, State: stored.State}
	raw, _ := encode(out)
	e.Ledger.PutReceipt("fulfill/"+r.QuoteID, raw)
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
