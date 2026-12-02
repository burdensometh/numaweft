package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

type PageKind string

const (
	Base PageKind = "base"
	Huge PageKind = "huge"
)

func (k PageKind) Valid() bool { return k == Base || k == Huge }

type Node struct {
	ID         int                 `json:"id"`
	CPUs       []int               `json:"cpus"`
	Tier       string              `json:"tier"`
	Online     bool                `json:"online"`
	Capacity   map[PageKind]uint64 `json:"capacity"`
	PageSize   map[PageKind]uint64 `json:"page_size"`
	Attributes map[string]string   `json:"attributes,omitempty"`
}

type Topology struct {
	Version   int                    `json:"version"`
	Nodes     map[int]Node           `json:"nodes"`
	Distances map[int]map[int]uint32 `json:"distances"`
	Epoch     uint64                 `json:"epoch"`
}

func New(nodes []Node, distances map[int]map[int]uint32) (Topology, error) {
	t := Topology{Version: 2, Nodes: map[int]Node{}, Distances: distances, Epoch: 1}
	for _, n := range nodes {
		if _, exists := t.Nodes[n.ID]; exists {
			return Topology{}, fmt.Errorf("duplicate NUMA node %d", n.ID)
		}
		t.Nodes[n.ID] = cloneNode(n)
	}
	if err := t.Validate(); err != nil {
		return Topology{}, err
	}
	return t, nil
}

func cloneNode(n Node) Node {
	n.CPUs = append([]int(nil), n.CPUs...)
	n.Capacity = cloneU64Map(n.Capacity)
	n.PageSize = cloneU64Map(n.PageSize)
	if n.Attributes != nil {
		n.Attributes = map[string]string{}
		for k, v := range n.Attributes {
			n.Attributes[k] = v
		}
	}
	return n
}

func cloneU64Map(in map[PageKind]uint64) map[PageKind]uint64 {
	out := map[PageKind]uint64{}
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (t Topology) Clone() Topology {
	out := Topology{Version: t.Version, Epoch: t.Epoch, Nodes: map[int]Node{}, Distances: map[int]map[int]uint32{}}
	for id, n := range t.Nodes {
		out.Nodes[id] = cloneNode(n)
	}
	for a, row := range t.Distances {
		out.Distances[a] = map[int]uint32{}
		for b, d := range row {
			out.Distances[a][b] = d
		}
	}
	return out
}

func (t Topology) Validate() error {
	if t.Version != 1 && t.Version != 2 {
		return fmt.Errorf("unsupported topology version %d", t.Version)
	}
	if len(t.Nodes) == 0 {
		return errors.New("topology has no nodes")
	}
	cpuOwner := map[int]int{}
	for key := range t.Distances {
		if _, ok := t.Nodes[key]; !ok {
			return fmt.Errorf("distance row names unknown node %d", key)
		}
	}
	for id, n := range t.Nodes {
		if id != n.ID {
			return fmt.Errorf("node key %d differs from node id %d", id, n.ID)
		}
		if strings.TrimSpace(n.Tier) == "" {
			return fmt.Errorf("node %d has empty tier", id)
		}
		for _, k := range []PageKind{Base, Huge} {
			sz := n.PageSize[k]
			cap := n.Capacity[k]
			if sz == 0 {
				return fmt.Errorf("node %d has zero %s page size", id, k)
			}
			if cap%sz != 0 {
				return fmt.Errorf("node %d %s capacity %d is not page aligned to %d", id, k, cap, sz)
			}
		}
		for _, cpu := range n.CPUs {
			if cpu < 0 {
				return fmt.Errorf("node %d contains negative cpu %d", id, cpu)
			}
			if prior, ok := cpuOwner[cpu]; ok {
				return fmt.Errorf("cpu %d belongs to nodes %d and %d", cpu, prior, id)
			}
			cpuOwner[cpu] = id
		}
		row, ok := t.Distances[id]
		if !ok {
			return fmt.Errorf("missing distance row for node %d", id)
		}
		for peer := range row {
			if _, ok := t.Nodes[peer]; !ok {
				return fmt.Errorf("distance %d -> %d names unknown node %d", id, peer, peer)
			}
		}
		for peer := range t.Nodes {
			d, ok := row[peer]
			if !ok {
				return fmt.Errorf("missing distance %d -> %d", id, peer)
			}
			if id == peer && d != 10 {
				return fmt.Errorf("local distance %d -> %d must be 10, got %d", id, peer, d)
			}
			if id != peer && d <= 10 {
				return fmt.Errorf("remote distance %d -> %d must exceed 10, got %d", id, peer, d)
			}
		}
	}
	return nil
}

func (t Topology) NodeIDs(onlineOnly bool) []int {
	ids := make([]int, 0, len(t.Nodes))
	for id, n := range t.Nodes {
		if !onlineOnly || n.Online {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	return ids
}

func (t Topology) Distance(from, to int) (uint32, bool) {
	row, ok := t.Distances[from]
	if !ok {
		return 0, false
	}
	d, ok := row[to]
	return d, ok
}

// Directional reports whether this topology declares the v2 directional
// distance model. A v1 topology carries only a symmetric matrix.
func (t Topology) Directional() bool {
	return t.Version >= 2
}

// Symmetric reports whether every distance has an equal reverse. Legacy v1
// topologies are symmetric by definition; a v2 topology that still decodes
// symmetric is also treated as carrying the original (non-directional) basis.
func (t Topology) Symmetric() bool {
	for a, row := range t.Distances {
		for b, d := range row {
			if reverse, ok := t.Distances[b][a]; !ok || reverse != d {
				return false
			}
		}
	}
	return true
}

// HasNode reports whether id names a declared node. Callers use it to refuse to
// invent distances or placements for nodes an older format did not describe.
func (t Topology) HasNode(id int) bool {
	_, ok := t.Nodes[id]
	return ok
}

// MissingNodes returns the ids that this topology does not describe, sorted.
// An unknown id is never guessed at; callers surface it as an explicit error.
func (t Topology) MissingNodes(ids []int) []int {
	out := []int{}
	seen := map[int]bool{}
	for _, id := range ids {
		if !t.HasNode(id) && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Ints(out)
	return out
}

// CloneDistances returns a deep copy of a distance map so that a recorded
// distance basis cannot be mutated when the live topology is upgraded.
func CloneDistances(in map[int]map[int]uint32) map[int]map[int]uint32 {
	if in == nil {
		return nil
	}
	out := make(map[int]map[int]uint32, len(in))
	for a, row := range in {
		cp := make(map[int]uint32, len(row))
		for b, d := range row {
			cp[b] = d
		}
		out[a] = cp
	}
	return out
}

func (t Topology) CPUNode(cpu int) (int, bool) {
	for id, n := range t.Nodes {
		for _, c := range n.CPUs {
			if c == cpu {
				return id, true
			}
		}
	}
	return 0, false
}

func (t Topology) Fingerprint() string {
	b, _ := json.Marshal(t.canonical())
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func (t Topology) canonical() any {
	type distance struct {
		From  int    `json:"from"`
		To    int    `json:"to"`
		Value uint32 `json:"value"`
	}
	type node struct {
		ID           int    `json:"id"`
		CPUs         []int  `json:"cpus"`
		Tier         string `json:"tier"`
		Online       bool   `json:"online"`
		BaseCapacity uint64 `json:"base_capacity"`
		HugeCapacity uint64 `json:"huge_capacity"`
		BaseSize     uint64 `json:"base_size"`
		HugeSize     uint64 `json:"huge_size"`
	}
	nodes := []node{}
	for _, id := range t.NodeIDs(false) {
		n := t.Nodes[id]
		cpus := append([]int(nil), n.CPUs...)
		sort.Ints(cpus)
		nodes = append(nodes, node{id, cpus, n.Tier, n.Online, n.Capacity[Base], n.Capacity[Huge], n.PageSize[Base], n.PageSize[Huge]})
	}
	ds := []distance{}
	for _, a := range t.NodeIDs(false) {
		for _, b := range t.NodeIDs(false) {
			ds = append(ds, distance{a, b, t.Distances[a][b]})
		}
	}
	return struct {
		Version   int        `json:"version"`
		Epoch     uint64     `json:"epoch"`
		Nodes     []node     `json:"nodes"`
		Distances []distance `json:"distances"`
	}{t.Version, t.Epoch, nodes, ds}
}

func (t *Topology) SetOnline(id int, online bool) error {
	n, ok := t.Nodes[id]
	if !ok {
		return fmt.Errorf("unknown node %d", id)
	}
	if n.Online == online {
		return nil
	}
	n.Online = online
	t.Nodes[id] = n
	t.Epoch++
	return nil
}

func (t Topology) Closest(source []int, candidates []int) (int, uint64, error) {
	if len(source) == 0 || len(candidates) == 0 {
		return 0, 0, errors.New("source and candidate sets must be non-empty")
	}
	best, bestCost := 0, ^uint64(0)
	for _, candidate := range candidates {
		n, ok := t.Nodes[candidate]
		if !ok || !n.Online {
			continue
		}
		var cost uint64
		for _, src := range source {
			d, ok := t.Distance(src, candidate)
			if !ok {
				return 0, 0, fmt.Errorf("missing distance %d -> %d", src, candidate)
			}
			cost += uint64(d)
		}
		if cost < bestCost || (cost == bestCost && candidate < best) {
			best, bestCost = candidate, cost
		}
	}
	if bestCost == ^uint64(0) {
		return 0, 0, errors.New("no online candidate")
	}
	return best, bestCost, nil
}
