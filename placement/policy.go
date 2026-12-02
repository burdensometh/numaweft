package placement

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"numaweft/ledger"
	"numaweft/topology"
)

type ConstraintMode string

const (
	ConstraintRequired  ConstraintMode = "required"
	ConstraintPreferred ConstraintMode = "preferred"
)

// Stable per-candidate reason codes. Hard-constraint codes also become the
// Candidate.Rejected value of the first violated hard rule; every applicable
// code (hard and soft) is listed in Candidate.Reasons in evaluation order.
const (
	ReasonUnknownNode     = "unknown-node"
	ReasonOffline         = "offline"
	ReasonNodeUnavailable = "node-unavailable"
	ReasonCapacity        = "capacity"
	ReasonDistance        = "distance"
	ReasonMinimumFree     = "minimum-free"
	ReasonHardShare       = "hard-share"
	ReasonRequiredTier    = "required-tier"
	ReasonMaximumDistance = "maximum-distance"
	ReasonMissingDistance = "missing-distance"
	ReasonSoftShare       = "soft-share"
	ReasonDistancePenalty = "distance-penalty"
	ReasonPreferredTier   = "preferred-tier"
	ReasonSpread          = "spread"
)

type TierRule struct {
	Tier   string         `json:"tier"`
	Mode   ConstraintMode `json:"mode"`
	Weight uint64         `json:"weight"`
}

type DistanceRule struct {
	Maximum uint32         `json:"maximum"`
	Mode    ConstraintMode `json:"mode"`
	Weight  uint64         `json:"weight"`
}

type ShareRule struct {
	SoftBytes uint64 `json:"soft_bytes"`
	HardBytes uint64 `json:"hard_bytes"`
	Weight    uint64 `json:"weight"`
}

type Policy struct {
	Name        string                          `json:"name"`
	Tiers       []TierRule                      `json:"tiers,omitempty"`
	Distance    *DistanceRule                   `json:"distance,omitempty"`
	Share       map[topology.PageKind]ShareRule `json:"share,omitempty"`
	MinFree     map[topology.PageKind]uint64    `json:"min_free,omitempty"`
	SpreadNodes int                             `json:"spread_nodes,omitempty"`
}

func (p Policy) Validate() error {
	if strings.TrimSpace(p.Name) == "" {
		return errors.New("policy name is required")
	}
	seen := map[string]bool{}
	for _, rule := range p.Tiers {
		if strings.TrimSpace(rule.Tier) == "" {
			return errors.New("tier rule has empty tier")
		}
		if rule.Mode != ConstraintRequired && rule.Mode != ConstraintPreferred {
			return fmt.Errorf("tier %s has invalid mode %q", rule.Tier, rule.Mode)
		}
		if seen[rule.Tier] {
			return fmt.Errorf("tier %s appears more than once", rule.Tier)
		}
		seen[rule.Tier] = true
	}
	if p.Distance != nil {
		if p.Distance.Maximum < 10 {
			return errors.New("maximum distance cannot be below local distance")
		}
		if p.Distance.Mode != ConstraintRequired && p.Distance.Mode != ConstraintPreferred {
			return errors.New("distance mode is invalid")
		}
	}
	for kind, rule := range p.Share {
		if !kind.Valid() {
			return fmt.Errorf("invalid share page kind %q", kind)
		}
		if rule.HardBytes > 0 && rule.SoftBytes > rule.HardBytes {
			return fmt.Errorf("%s soft share exceeds hard share", kind)
		}
	}
	for kind := range p.MinFree {
		if !kind.Valid() {
			return fmt.Errorf("invalid min-free page kind %q", kind)
		}
	}
	if p.SpreadNodes < 0 {
		return errors.New("spread_nodes cannot be negative")
	}
	return nil
}

type Evaluation struct {
	Node       int      `json:"node"`
	Allowed    bool     `json:"allowed"`
	Penalty    uint64   `json:"penalty"`
	Reasons    []string `json:"reasons"`
	ProcessUse uint64   `json:"process_use"`
	TotalUse   uint64   `json:"total_use"`
	Free       uint64   `json:"free"`
}

func EvaluatePolicy(policy Policy, t topology.Topology, store *ledger.Store, process ledger.Process, kind topology.PageKind, bytes uint64) ([]Evaluation, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	pages := store.PagesForProcess(process.ID)
	processUse := map[int]uint64{}
	occupied := map[int]bool{}
	for _, page := range pages {
		if page.Kind == kind {
			processUse[page.Node] += page.Bytes
			occupied[page.Node] = true
		}
	}
	sources := []int{}
	for _, cpu := range process.CPUs {
		if node, ok := t.CPUNode(cpu); ok && !ledger.ContainsInt(sources, node) {
			sources = append(sources, node)
		}
	}
	if len(sources) == 0 {
		sources = append(sources, process.AllowedNodes...)
	}
	out := []Evaluation{}
	for _, id := range process.AllowedNodes {
		e := Evaluation{Node: id, Allowed: true, ProcessUse: processUse[id]}
		node, ok := t.Nodes[id]
		if !ok || !node.Online {
			e.Allowed = false
			e.Reasons = append(e.Reasons, ReasonNodeUnavailable)
			out = append(out, e)
			continue
		}
		u := store.Usage(id, kind)
		e.TotalUse = u.Used + u.Reserved
		if node.Capacity[kind] >= e.TotalUse {
			e.Free = node.Capacity[kind] - e.TotalUse
		}
		if e.Free < bytes+policy.MinFree[kind] {
			e.Allowed = false
			e.Reasons = append(e.Reasons, ReasonMinimumFree)
		}
		if rule, ok := policy.Share[kind]; ok {
			next := e.ProcessUse + bytes
			if rule.HardBytes > 0 && next > rule.HardBytes {
				e.Allowed = false
				e.Reasons = append(e.Reasons, ReasonHardShare)
			} else if rule.SoftBytes > 0 && next > rule.SoftBytes {
				e.Penalty += (next - rule.SoftBytes) / max(1, node.PageSize[kind]) * rule.Weight
				e.Reasons = append(e.Reasons, ReasonSoftShare)
			}
		}
		matchedTier := false
		requiredTier := false
		for _, rule := range policy.Tiers {
			if rule.Mode == ConstraintRequired {
				requiredTier = true
			}
			if rule.Tier == node.Tier {
				matchedTier = true
				if rule.Mode == ConstraintPreferred {
					e.Penalty += rule.Weight
				}
			}
		}
		if requiredTier && !matchedTier {
			e.Allowed = false
			e.Reasons = append(e.Reasons, ReasonRequiredTier)
		}
		if policy.Distance != nil {
			worst := uint32(0)
			for _, src := range sources {
				d, ok := t.Distance(src, id)
				if !ok {
					e.Allowed = false
					e.Reasons = append(e.Reasons, ReasonMissingDistance)
					continue
				}
				if d > worst {
					worst = d
				}
			}
			if worst > policy.Distance.Maximum {
				if policy.Distance.Mode == ConstraintRequired {
					e.Allowed = false
					e.Reasons = append(e.Reasons, ReasonMaximumDistance)
				} else {
					e.Penalty += uint64(worst-policy.Distance.Maximum) * policy.Distance.Weight
					e.Reasons = append(e.Reasons, ReasonDistancePenalty)
				}
			}
		}
		if policy.SpreadNodes > 0 && len(occupied) < policy.SpreadNodes && occupied[id] {
			e.Penalty += 1_000_000_000
			e.Reasons = append(e.Reasons, ReasonSpread)
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Allowed != out[j].Allowed {
			return out[i].Allowed
		}
		if out[i].Penalty != out[j].Penalty {
			return out[i].Penalty < out[j].Penalty
		}
		if out[i].Free != out[j].Free {
			return out[i].Free > out[j].Free
		}
		return out[i].Node < out[j].Node
	})
	return out, nil
}

type PolicySet struct {
	Default         string            `json:"default"`
	Policies        map[string]Policy `json:"policies"`
	ProcessBindings map[string]string `json:"process_bindings"`
}

func (s PolicySet) Validate() error {
	if len(s.Policies) == 0 {
		return errors.New("no placement policies")
	}
	if _, ok := s.Policies[s.Default]; !ok {
		return fmt.Errorf("default policy %q does not exist", s.Default)
	}
	for name, p := range s.Policies {
		if name != p.Name {
			return fmt.Errorf("policy key %q differs from name %q", name, p.Name)
		}
		if err := p.Validate(); err != nil {
			return fmt.Errorf("policy %s: %w", name, err)
		}
	}
	for process, name := range s.ProcessBindings {
		if process == "" {
			return errors.New("empty process binding")
		}
		if _, ok := s.Policies[name]; !ok {
			return fmt.Errorf("process %s binds unknown policy %s", process, name)
		}
	}
	return nil
}
func (s PolicySet) ForProcess(processID string) (Policy, error) {
	if err := s.Validate(); err != nil {
		return Policy{}, err
	}
	name := s.Default
	if bound, ok := s.ProcessBindings[processID]; ok {
		name = bound
	}
	return s.Policies[name], nil
}
