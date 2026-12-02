package topology

import (
	"errors"
	"fmt"
	"sort"
)

type ChangeKind string

const (
	NodeAdded       ChangeKind = "node-added"
	NodeRemoved     ChangeKind = "node-removed"
	NodeOnline      ChangeKind = "node-online"
	NodeOffline     ChangeKind = "node-offline"
	CPUSetChanged   ChangeKind = "cpu-set-changed"
	TierChanged     ChangeKind = "tier-changed"
	CapacityChanged ChangeKind = "capacity-changed"
	PageSizeChanged ChangeKind = "page-size-changed"
	DistanceChanged ChangeKind = "distance-changed"
)

type Change struct {
	Kind     ChangeKind `json:"kind"`
	Node     int        `json:"node"`
	Peer     *int       `json:"peer,omitempty"`
	PageKind *PageKind  `json:"page_kind,omitempty"`
	Before   any        `json:"before,omitempty"`
	After    any        `json:"after,omitempty"`
}

type Diff struct {
	FromFingerprint string   `json:"from_fingerprint"`
	ToFingerprint   string   `json:"to_fingerprint"`
	FromEpoch       uint64   `json:"from_epoch"`
	ToEpoch         uint64   `json:"to_epoch"`
	Changes         []Change `json:"changes"`
}

func Compare(before, after Topology) Diff {
	d := Diff{FromFingerprint: before.Fingerprint(), ToFingerprint: after.Fingerprint(), FromEpoch: before.Epoch, ToEpoch: after.Epoch}
	all := map[int]bool{}
	for id := range before.Nodes {
		all[id] = true
	}
	for id := range after.Nodes {
		all[id] = true
	}
	ids := make([]int, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		a, aok := before.Nodes[id]
		b, bok := after.Nodes[id]
		switch {
		case !aok:
			d.Changes = append(d.Changes, Change{Kind: NodeAdded, Node: id, After: b})
			continue
		case !bok:
			d.Changes = append(d.Changes, Change{Kind: NodeRemoved, Node: id, Before: a})
			continue
		}
		if a.Online != b.Online {
			kind := NodeOnline
			if !b.Online {
				kind = NodeOffline
			}
			d.Changes = append(d.Changes, Change{Kind: kind, Node: id, Before: a.Online, After: b.Online})
		}
		if !sameInts(a.CPUs, b.CPUs) {
			d.Changes = append(d.Changes, Change{Kind: CPUSetChanged, Node: id, Before: SortedCPUs(a.CPUs), After: SortedCPUs(b.CPUs)})
		}
		if a.Tier != b.Tier {
			d.Changes = append(d.Changes, Change{Kind: TierChanged, Node: id, Before: a.Tier, After: b.Tier})
		}
		for _, k := range []PageKind{Base, Huge} {
			kind := k
			if a.Capacity[k] != b.Capacity[k] {
				d.Changes = append(d.Changes, Change{Kind: CapacityChanged, Node: id, PageKind: &kind, Before: a.Capacity[k], After: b.Capacity[k]})
			}
			if a.PageSize[k] != b.PageSize[k] {
				d.Changes = append(d.Changes, Change{Kind: PageSizeChanged, Node: id, PageKind: &kind, Before: a.PageSize[k], After: b.PageSize[k]})
			}
		}
	}
	for _, from := range ids {
		if _, ok := before.Nodes[from]; !ok {
			continue
		}
		if _, ok := after.Nodes[from]; !ok {
			continue
		}
		for _, to := range ids {
			av, aok := before.Distance(from, to)
			bv, bok := after.Distance(from, to)
			if aok && bok && av != bv {
				peer := to
				d.Changes = append(d.Changes, Change{Kind: DistanceChanged, Node: from, Peer: &peer, Before: av, After: bv})
			}
		}
	}
	return d
}

func (d Diff) Breaking() []Change {
	out := []Change{}
	for _, c := range d.Changes {
		switch c.Kind {
		case NodeRemoved, NodeOffline, CPUSetChanged, TierChanged, CapacityChanged, PageSizeChanged, DistanceChanged:
			out = append(out, c)
		}
	}
	return out
}

type CapacityClaim struct {
	Node int      `json:"node"`
	Kind PageKind `json:"kind"`
	Used uint64   `json:"used"`
}

type AdmissionImpact struct {
	Safe             bool            `json:"safe"`
	RemovedNodes     []int           `json:"removed_nodes,omitempty"`
	OfflineNodes     []int           `json:"offline_nodes,omitempty"`
	CapacityDeficits []CapacityClaim `json:"capacity_deficits,omitempty"`
	PageSizeChanges  []Change        `json:"page_size_changes,omitempty"`
}

func AssessUpdate(before, after Topology, claims []CapacityClaim) (AdmissionImpact, error) {
	if err := before.Validate(); err != nil {
		return AdmissionImpact{}, fmt.Errorf("before topology: %w", err)
	}
	if err := after.Validate(); err != nil {
		return AdmissionImpact{}, fmt.Errorf("after topology: %w", err)
	}
	impact := AdmissionImpact{Safe: true}
	diff := Compare(before, after)
	for _, c := range diff.Changes {
		switch c.Kind {
		case NodeRemoved:
			impact.RemovedNodes = append(impact.RemovedNodes, c.Node)
		case NodeOffline:
			impact.OfflineNodes = append(impact.OfflineNodes, c.Node)
		case PageSizeChanged:
			impact.PageSizeChanges = append(impact.PageSizeChanges, c)
		}
	}
	for _, claim := range claims {
		n, ok := after.Nodes[claim.Node]
		if !ok || !n.Online || claim.Used > n.Capacity[claim.Kind] {
			impact.CapacityDeficits = append(impact.CapacityDeficits, claim)
		}
	}
	impact.Safe = len(impact.RemovedNodes) == 0 && len(impact.OfflineNodes) == 0 && len(impact.CapacityDeficits) == 0 && len(impact.PageSizeChanges) == 0
	return impact, nil
}

func (t *Topology) Replace(next Topology, expectedEpoch uint64) error {
	if t.Epoch != expectedEpoch {
		return fmt.Errorf("topology epoch conflict: current=%d expected=%d", t.Epoch, expectedEpoch)
	}
	if err := next.Validate(); err != nil {
		return err
	}
	if next.Fingerprint() == t.Fingerprint() {
		return nil
	}
	next.Epoch = t.Epoch + 1
	*t = next.Clone()
	return nil
}

// UpgradeResult describes the outcome of promoting a symmetric topology to the
// directional distance model.
type UpgradeResult struct {
	NodeIDs       []int   `json:"node_ids"`
	DistanceCount int     `json:"distance_count"`
	Blocked       []Block `json:"blocked,omitempty"`
}

// Block is a batch item that cannot proceed because an upgrade made its
// target or source meaningless. A blocked item is reported, never guessed.
type Block struct {
	Node    int    `json:"node,omitempty"`
	Peer    int    `json:"peer,omitempty"`
	BatchID string `json:"batch_id,omitempty"`
	Move    int    `json:"move,omitempty"`
	Reason  string `json:"reason"`
}

// UpgradeDirectional converts a symmetric (v1-style) topology into the
// directional v2 model and verifies the result against the query set callers
// already depend on. It does not invent distances: every directional entry is
// derived from the legacy symmetric value, and every declared node keeps a
// complete row. If the result does not validate it is refused and the current
// topology is left untouched.
func (t *Topology) UpgradeDirectional(expectedEpoch uint64) (UpgradeResult, error) {
	if t.Epoch != expectedEpoch {
		return UpgradeResult{}, fmt.Errorf("topology epoch conflict: current=%d expected=%d", t.Epoch, expectedEpoch)
	}
	if !t.Symmetric() {
		return UpgradeResult{}, errors.New("topology already carries directional distances")
	}
	next := t.Clone()
	next.Version = 2
	// Normalize every declared pair to the symmetric value. Missing pairs are
	// resolved only from an existing mirror; a pair that neither direction
	// describes aborts the upgrade rather than being guessed.
	ids := t.NodeIDs(false)
	for _, a := range ids {
		if next.Distances[a] == nil {
			next.Distances[a] = map[int]uint32{}
		}
		for _, b := range ids {
			if _, ok := next.Distances[a][b]; ok {
				continue
			}
			if d, ok := next.Distances[b][a]; ok {
				next.Distances[a][b] = d
				continue
			}
			return UpgradeResult{}, fmt.Errorf("no distance recorded for %d -> %d; refusing to guess", a, b)
		}
	}
	if err := next.Validate(); err != nil {
		return UpgradeResult{}, err
	}
	next.Epoch = t.Epoch + 1
	*t = next
	out := UpgradeResult{NodeIDs: ids}
	for _, a := range ids {
		out.DistanceCount += len(t.Distances[a])
	}
	return out, nil
}

func (t Topology) ValidateCPUSet(cpus []int, allowedNodes []int) error {
	if len(cpus) == 0 {
		return nil
	}
	if len(allowedNodes) == 0 {
		return errors.New("allowed nodes are empty")
	}
	for _, cpu := range cpus {
		node, ok := t.CPUNode(cpu)
		if !ok {
			return fmt.Errorf("cpu %d is unknown", cpu)
		}
		if !contains(allowedNodes, node) {
			return fmt.Errorf("cpu %d belongs to node %d outside allowed memory nodes", cpu, node)
		}
	}
	return nil
}

func SortedCPUs(in []int) []int {
	out := append([]int(nil), in...)
	sort.Ints(out)
	return out
}

func sameInts(a, b []int) bool {
	a = SortedCPUs(a)
	b = SortedCPUs(b)
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func contains(in []int, v int) bool {
	for _, item := range in {
		if item == v {
			return true
		}
	}
	return false
}
