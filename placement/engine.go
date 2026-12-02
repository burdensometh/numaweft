package placement

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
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
	// Policy is an optional inline placement policy applied to this request
	// with highest precedence. When nil, PolicyName is looked up in the
	// engine's PolicySet, then the process's policy_name binding, then the
	// PolicySet process binding/default. With no policy at all the legacy
	// process tier-preference ranking is used unchanged.
	Policy     *Policy `json:"policy,omitempty"`
	PolicyName string  `json:"policy_name,omitempty"`
}
type Candidate struct {
	Node         int    `json:"node"`
	Tier         string `json:"tier"`
	Free         uint64 `json:"free"`
	DistanceCost uint64 `json:"distance_cost"`
	TierRank     int    `json:"tier_rank"`
	Score        uint64 `json:"score"`
	// Penalty is the deterministic sum of weighted soft-policy violations.
	// Lower is better; hard-constraint failures are reported via Rejected and
	// Reasons and never participate in selection.
	Penalty  uint64   `json:"penalty,omitempty"`
	Reasons  []string `json:"reasons,omitempty"`
	Rejected string   `json:"rejected,omitempty"`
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
	// Policy is the effective policy used for the placement, or nil when the
	// legacy process-preference ranking applied.
	Policy     *Policy     `json:"policy,omitempty"`
	Candidates []Candidate `json:"candidates"`
	Replayed   bool        `json:"replayed"`
}

type Engine struct {
	Topology func() topology.Topology
	Ledger   *ledger.Store
	Backend  residency.Backend
	seq      atomic.Uint64
	Now      func() time.Time

	policiesMu sync.RWMutex
	// Policies is the optional policy catalog used for named, process-bound
	// and default policies. PolicySet is an accepted alias field for callers
	// that configure the engine struct directly.
	Policies  *PolicySet
	PolicySet *PolicySet
}

func New(t func() topology.Topology, l *ledger.Store, b residency.Backend) *Engine {
	return &Engine{Topology: t, Ledger: l, Backend: b, Now: time.Now}
}

// SetPolicySet installs (or clears when ps is nil) the policy catalog used by
// allocations that do not carry an inline policy. The set is validated before
// it is published.
func (e *Engine) SetPolicySet(ps *PolicySet) error {
	if ps != nil {
		if err := ps.Validate(); err != nil {
			return err
		}
	}
	e.policiesMu.Lock()
	defer e.policiesMu.Unlock()
	e.Policies = ps
	e.PolicySet = ps
	return nil
}

// PolicyCatalog returns the configured policy catalog, if any.
func (e *Engine) PolicyCatalog() *PolicySet {
	e.policiesMu.RLock()
	defer e.policiesMu.RUnlock()
	if e.Policies != nil {
		return e.Policies
	}
	return e.PolicySet
}

func (e *Engine) activePolicySet() *PolicySet { return e.PolicyCatalog() }

// resolvePolicy selects the effective policy for a request. The precedence is:
// inline request policy > request policy_name > process policy_name >
// PolicySet process binding/default > no policy (legacy ranking).
func (e *Engine) resolvePolicy(r Request, p ledger.Process) (*Policy, error) {
	if r.Policy != nil {
		pol := *r.Policy
		if strings.TrimSpace(pol.Name) == "" {
			pol.Name = "request"
		}
		if err := pol.Validate(); err != nil {
			return nil, fmt.Errorf("invalid allocation policy: %w", err)
		}
		return &pol, nil
	}
	set := e.activePolicySet()
	if r.PolicyName != "" {
		if set == nil {
			return nil, fmt.Errorf("policy %q requested but no policy set is configured", r.PolicyName)
		}
		pol, ok := set.Policies[r.PolicyName]
		if !ok {
			return nil, fmt.Errorf("unknown policy %q", r.PolicyName)
		}
		if err := pol.Validate(); err != nil {
			return nil, fmt.Errorf("policy %q: %w", r.PolicyName, err)
		}
		return &pol, nil
	}
	if p.PolicyName != "" {
		if set == nil {
			return nil, fmt.Errorf("process %q binds policy %q but no policy set is configured", p.ID, p.PolicyName)
		}
		pol, ok := set.Policies[p.PolicyName]
		if !ok {
			return nil, fmt.Errorf("process %q binds unknown policy %q", p.ID, p.PolicyName)
		}
		if err := pol.Validate(); err != nil {
			return nil, fmt.Errorf("policy %q: %w", p.PolicyName, err)
		}
		return &pol, nil
	}
	if set != nil {
		pol, err := set.ForProcess(p.ID)
		if err != nil {
			return nil, err
		}
		return &pol, nil
	}
	return nil, nil
}

func (e *Engine) Allocate(r Request) (Receipt, error) {
	if r.RequestID == "" || r.ProcessID == "" || r.MappingID == "" {
		return Receipt{}, errors.New("request, process and mapping ids are required")
	}
	// Idempotency key first: a repeated request replays the stored receipt and
	// never creates another mapping, reservation or page charge.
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
	pol, err := e.resolvePolicy(r, p)
	if err != nil {
		return Receipt{RequestID: r.RequestID, ProcessID: r.ProcessID, MappingID: r.MappingID, Kind: r.Kind, Bytes: r.Bytes}, err
	}
	t := e.Topology()
	candidates := e.rankWithPolicy(t, p, r, pol)
	eligible := []Candidate{}
	for _, c := range candidates {
		if c.Rejected == "" {
			eligible = append(eligible, c)
		}
	}
	if len(eligible) == 0 {
		// Return the explained candidates together with the error so callers
		// (Go API and JSON result payloads) can inspect every rejection.
		return Receipt{RequestID: r.RequestID, ProcessID: r.ProcessID, MappingID: r.MappingID, Kind: r.Kind, Bytes: r.Bytes, Candidates: candidates},
			fmt.Errorf("no eligible NUMA node: %s", summarize(candidates))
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
	// The policy minimum-free headroom is enforced both in ranking (for the
	// per-candidate explanation) and atomically at reservation time by
	// shrinking the admission cap. This makes the hard floor hold even under
	// concurrent allocations.
	reserveCap := node.Capacity[r.Kind]
	if pol != nil {
		if mf := pol.MinFree[r.Kind]; mf > 0 {
			if mf >= reserveCap {
				reserveCap = 0
			} else {
				reserveCap -= mf
			}
		}
	}
	res, err := e.Ledger.Reserve(ledger.Reservation{ID: reservationID, ProcessID: r.ProcessID, Node: chosen.Node, Kind: r.Kind, Bytes: r.Bytes, Purpose: "allocation"}, reserveCap)
	if err != nil {
		return Receipt{}, err
	}
	_ = res
	pages := make([]ledger.Page, 0, r.Bytes/pageSize)
	observed := make([]residency.Observation, 0, cap(pages))
	for i := uint64(0); i < r.Bytes/pageSize; i++ {
		id := ledger.PageID{ProcessID: r.ProcessID, MappingID: r.MappingID, Index: i, Generation: 1}
		page := ledger.Page{ID: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Pinned: r.Pinned}
		pages = append(pages, page)
		observed = append(observed, residency.Observation{Page: id, Node: chosen.Node, Kind: r.Kind, Bytes: pageSize, Generation: 1})
	}
	if err := e.Backend.Materialize(observed); err != nil {
		e.Ledger.ReleaseReservation(reservationID)
		return Receipt{}, fmt.Errorf("materialize pages: %w", err)
	}
	pages, err = e.Ledger.CommitPages(reservationID, pages)
	if err != nil {
		return Receipt{}, err
	}
	out := Receipt{RequestID: r.RequestID, ProcessID: r.ProcessID, MappingID: r.MappingID, Node: chosen.Node, Tier: chosen.Tier, Kind: r.Kind, Bytes: r.Bytes, PageSize: pageSize, Pages: pages, DistanceCost: chosen.DistanceCost, Charge: r.Bytes, Policy: pol, Candidates: candidates}
	raw, _ := encode(out)
	e.Ledger.PutReceipt("allocate/"+r.RequestID, raw)
	return out, nil
}

// rank preserves the historical three-argument entry point for callers and
// tests that drive the legacy ranking directly.
func (e *Engine) rank(t topology.Topology, p ledger.Process, r Request) []Candidate {
	return e.rankWithPolicy(t, p, r, nil)
}

// rankWithPolicy evaluates every candidate node in a stable order (the
// process's sorted allowed nodes, intersected with the request's preferred
// nodes). Hard policy constraints mark a candidate rejected with all violated
// reason codes; soft policy rules accumulate a deterministic penalty. The
// final ordering is a total order with node id as the last tie-break, so
// repeated runs and map iteration never change the choice.
func (e *Engine) rankWithPolicy(t topology.Topology, p ledger.Process, r Request, pol *Policy) []Candidate {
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
	// Existing process footprint of the requested page kind; feeds the
	// per-process share rules and spread rule.
	processUse := map[int]uint64{}
	occupied := map[int]bool{}
	for _, page := range e.Ledger.PagesForProcess(p.ID) {
		if page.Kind == r.Kind {
			processUse[page.Node] += page.Bytes
			occupied[page.Node] = true
		}
	}
	out := []Candidate{}
	for _, id := range allowed {
		c := Candidate{Node: id, TierRank: 999}
		addHard := func(code string) {
			c.Reasons = append(c.Reasons, code)
			if c.Rejected == "" {
				c.Rejected = code
			}
		}
		addSoft := func(code string) { c.Reasons = append(c.Reasons, code) }

		n, ok := t.Nodes[id]
		if !ok {
			addHard(ReasonUnknownNode)
			out = append(out, c)
			continue
		}
		c.Tier = n.Tier
		if !n.Online {
			addHard(ReasonOffline)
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
		totalUsed := u.Used + u.Reserved
		if n.Capacity[r.Kind] >= totalUsed {
			c.Free = n.Capacity[r.Kind] - totalUsed
		}
		if c.Free < r.Bytes {
			addHard(ReasonCapacity)
		}

		if pol != nil {
			if mf := pol.MinFree[r.Kind]; mf > 0 {
				need := saturatingAdd(r.Bytes, mf)
				if c.Free < need {
					addHard(ReasonMinimumFree)
				}
			}
			if rule, ok := pol.Share[r.Kind]; ok {
				next := saturatingAdd(processUse[id], r.Bytes)
				if rule.HardBytes > 0 && next > rule.HardBytes {
					addHard(ReasonHardShare)
				}
				if rule.SoftBytes > 0 && next > rule.SoftBytes {
					excessPages := (next - rule.SoftBytes) / max(1, n.PageSize[r.Kind])
					c.Penalty += excessPages * rule.Weight
					addSoft(ReasonSoftShare)
				}
			}
			requiredTier := false
			for _, rule := range pol.Tiers {
				if rule.Mode == ConstraintRequired && rule.Tier == n.Tier {
					requiredTier = true
					break
				}
			}
			hasRequiredTierRule := false
			for _, rule := range pol.Tiers {
				if rule.Mode == ConstraintRequired {
					hasRequiredTierRule = true
					break
				}
			}
			if hasRequiredTierRule && !requiredTier {
				addHard(ReasonRequiredTier)
			}
			for _, rule := range pol.Tiers {
				if rule.Mode != ConstraintPreferred {
					continue
				}
				if rule.Tier == n.Tier {
					continue // matching a preferred tier costs nothing
				}
				c.Penalty += rule.Weight
				addSoft(ReasonPreferredTier)
			}
			worst := uint32(0)
			missingDistance := false
			for _, src := range sources {
				d, ok := t.Distance(src, id)
				if !ok {
					missingDistance = true
					break
				}
				c.DistanceCost += uint64(d)
				if d > worst {
					worst = d
				}
			}
			if missingDistance {
				addHard(ReasonMissingDistance)
			} else if pol.Distance != nil && worst > pol.Distance.Maximum {
				if pol.Distance.Mode == ConstraintRequired {
					addHard(ReasonMaximumDistance)
				} else {
					c.Penalty += uint64(worst-pol.Distance.Maximum) * pol.Distance.Weight
					addSoft(ReasonDistancePenalty)
				}
			}
			if pol.SpreadNodes > 0 && len(occupied) < pol.SpreadNodes && occupied[id] {
				c.Penalty += 1_000_000_000
				addSoft(ReasonSpread)
			}
		} else {
			for _, src := range sources {
				d, ok := t.Distance(src, id)
				if !ok {
					addHard(ReasonDistance)
					break
				}
				c.DistanceCost += uint64(d)
			}
		}

		if c.Rejected == "" {
			c.Score = uint64(c.TierRank)*1_000_000_000 + c.DistanceCost*1_000_000 + (n.Capacity[r.Kind]-c.Free)/max(1, n.PageSize[r.Kind])
		}
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool {
		eligibleI, eligibleJ := out[i].Rejected == "", out[j].Rejected == ""
		if eligibleI != eligibleJ {
			return eligibleI
		}
		if !eligibleI {
			// Rejected candidates keep the stable node-id order.
			return out[i].Node < out[j].Node
		}
		if pol != nil && out[i].Penalty != out[j].Penalty {
			return out[i].Penalty < out[j].Penalty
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

// summarize renders every candidate's verdict for the rejection error. Hard
// reason codes are included verbatim so callers can machine-check why each
// node was refused.
func summarize(c []Candidate) string {
	parts := []string{}
	for _, x := range c {
		if x.Rejected == "" {
			continue
		}
		reasons := x.Reasons
		if len(reasons) == 0 {
			reasons = []string{x.Rejected}
		}
		parts = append(parts, fmt.Sprintf("node%d=%s(tier=%s,free=%d,distance_cost=%d)", x.Node, strings.Join(reasons, "+"), x.Tier, x.Free, x.DistanceCost))
	}
	return strings.Join(parts, "; ")
}
func saturatingAdd(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}
func max(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
