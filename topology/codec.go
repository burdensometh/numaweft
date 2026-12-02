package topology

import (
	"encoding/json"
	"fmt"
)

type wireNode struct {
	ID           int    `json:"id"`
	CPUs         []int  `json:"cpus"`
	Tier         string `json:"tier"`
	Online       *bool  `json:"online,omitempty"`
	BaseCapacity uint64 `json:"base_capacity"`
	HugeCapacity uint64 `json:"huge_capacity"`
	BasePageSize uint64 `json:"base_page_size"`
	HugePageSize uint64 `json:"huge_page_size"`
}

type wireDistance struct {
	From  int    `json:"from"`
	To    int    `json:"to"`
	Value uint32 `json:"value"`
}
type wireTopology struct {
	Version   int            `json:"version"`
	Epoch     uint64         `json:"epoch,omitempty"`
	Nodes     []wireNode     `json:"nodes"`
	Distances []wireDistance `json:"distances"`
}

// Decode accepts the current asymmetric list format and a v1 symmetric matrix.
func Decode(data []byte) (Topology, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return Topology{}, fmt.Errorf("decode topology: %w", err)
	}
	var version int
	if b := raw["version"]; b != nil {
		_ = json.Unmarshal(b, &version)
	}
	if version == 0 {
		version = 1
	}
	var nodes []wireNode
	if err := json.Unmarshal(raw["nodes"], &nodes); err != nil {
		return Topology{}, fmt.Errorf("decode nodes: %w", err)
	}
	// Preserve the declared source version. A v1 document is still normalized
	// into the directional in-memory shape (symmetric rows are mirrored), but
	// the version marker is retained so an upgrade from v1 to v2 can be
	// distinguished from an already-directional topology.
	out := Topology{Version: version, Epoch: 1, Nodes: map[int]Node{}, Distances: map[int]map[int]uint32{}}
	for _, w := range nodes {
		online := true
		if w.Online != nil {
			online = *w.Online
		}
		if w.BasePageSize == 0 {
			w.BasePageSize = 4096
		}
		if w.HugePageSize == 0 {
			w.HugePageSize = 2 << 20
		}
		out.Nodes[w.ID] = Node{ID: w.ID, CPUs: w.CPUs, Tier: w.Tier, Online: online, Capacity: map[PageKind]uint64{Base: w.BaseCapacity, Huge: w.HugeCapacity}, PageSize: map[PageKind]uint64{Base: w.BasePageSize, Huge: w.HugePageSize}}
	}
	if version == 1 {
		var matrix map[string]map[string]uint32
		if err := json.Unmarshal(raw["distance_matrix"], &matrix); err != nil {
			return Topology{}, fmt.Errorf("decode v1 distance_matrix: %w", err)
		}
		for id := range out.Nodes {
			out.Distances[id] = map[int]uint32{}
		}
		for from, row := range matrix {
			var a int
			if _, err := fmt.Sscanf(from, "%d", &a); err != nil {
				return Topology{}, fmt.Errorf("bad node id %q", from)
			}
			if _, ok := out.Nodes[a]; !ok {
				return Topology{}, fmt.Errorf("v1 distance row names unknown node %d", a)
			}
			for to, d := range row {
				var b int
				if _, err := fmt.Sscanf(to, "%d", &b); err != nil {
					return Topology{}, fmt.Errorf("bad node id %q", to)
				}
				if _, ok := out.Nodes[b]; !ok {
					return Topology{}, fmt.Errorf("v1 distance %d -> %d names unknown node %d", a, b, b)
				}
				// A v1 matrix is symmetric. Fill both directions; the declared
				// value wins and is never overwritten by a mirrored copy.
				if _, exists := out.Distances[a][b]; !exists {
					out.Distances[a][b] = d
				}
				if _, exists := out.Distances[b][a]; !exists {
					out.Distances[b][a] = d
				}
			}
		}
	} else {
		var ds []wireDistance
		if err := json.Unmarshal(raw["distances"], &ds); err != nil {
			return Topology{}, fmt.Errorf("decode distances: %w", err)
		}
		for _, d := range ds {
			if _, ok := out.Nodes[d.From]; !ok {
				return Topology{}, fmt.Errorf("distance names unknown node %d", d.From)
			}
			if _, ok := out.Nodes[d.To]; !ok {
				return Topology{}, fmt.Errorf("distance names unknown node %d", d.To)
			}
			if out.Distances[d.From] == nil {
				out.Distances[d.From] = map[int]uint32{}
			}
			out.Distances[d.From][d.To] = d.Value
		}
		if b := raw["epoch"]; b != nil {
			_ = json.Unmarshal(b, &out.Epoch)
			if out.Epoch == 0 {
				out.Epoch = 1
			}
		}
	}
	if err := out.Validate(); err != nil {
		return Topology{}, err
	}
	return out, nil
}

func Encode(t Topology) ([]byte, error) {
	w := wireTopology{Version: 2, Epoch: t.Epoch}
	for _, id := range t.NodeIDs(false) {
		n := t.Nodes[id]
		online := n.Online
		w.Nodes = append(w.Nodes, wireNode{ID: id, CPUs: n.CPUs, Tier: n.Tier, Online: &online, BaseCapacity: n.Capacity[Base], HugeCapacity: n.Capacity[Huge], BasePageSize: n.PageSize[Base], HugePageSize: n.PageSize[Huge]})
	}
	for _, a := range t.NodeIDs(false) {
		for _, b := range t.NodeIDs(false) {
			w.Distances = append(w.Distances, wireDistance{a, b, t.Distances[a][b]})
		}
	}
	return json.MarshalIndent(w, "", "  ")
}
