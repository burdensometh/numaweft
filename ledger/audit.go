package ledger

import (
	"fmt"
	"sort"

	"numaweft/topology"
)

type InvariantIssue struct {
	Code       string `json:"code"`
	Entity     string `json:"entity"`
	Message    string `json:"message"`
	Repairable bool   `json:"repairable"`
}

type Audit struct {
	Generation          uint64              `json:"generation"`
	Issues              []InvariantIssue    `json:"issues"`
	Usage               map[ChargeKey]Usage `json:"usage"`
	ProcessBytes        map[string]uint64   `json:"process_bytes"`
	ProcessCharges      map[string]uint64   `json:"process_charges"`
	IncompleteBatches   []string            `json:"incomplete_batches"`
	ExpiredReservations []string            `json:"expired_reservations"`
}

func (s *Store) Audit(t topology.Topology) Audit {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a := Audit{Generation: s.Generation, Usage: map[ChargeKey]Usage{}, ProcessBytes: map[string]uint64{}, ProcessCharges: map[string]uint64{}}
	now := s.Now()
	for id, r := range s.Reservations {
		key := ChargeKey{Node: r.Node, Kind: r.Kind}
		u := a.Usage[key]
		u.Reserved += r.Bytes
		a.Usage[key] = u
		if !r.ExpiresAt.After(now) {
			a.ExpiredReservations = append(a.ExpiredReservations, id)
		}
		if _, ok := s.Processes[r.ProcessID]; !ok {
			a.Issues = append(a.Issues, InvariantIssue{Code: "reservation-owner", Entity: id, Message: "reservation owner does not exist", Repairable: true})
		}
	}
	for key, p := range s.Pages {
		if key != p.ID.String() {
			a.Issues = append(a.Issues, InvariantIssue{Code: "page-key", Entity: key, Message: "page map key does not match page identity"})
		}
		process, ok := s.Processes[p.ID.ProcessID]
		if !ok {
			a.Issues = append(a.Issues, InvariantIssue{Code: "page-owner", Entity: key, Message: "page owner does not exist"})
		} else if !ContainsInt(process.AllowedNodes, p.Node) && !p.Pinned {
			a.Issues = append(a.Issues, InvariantIssue{Code: "movable-stranded", Entity: key, Message: "movable page remains outside allowed nodes", Repairable: true})
		}
		mapping, ok := s.Mappings[p.ID.MappingID]
		if !ok || mapping.ProcessID != p.ID.ProcessID {
			a.Issues = append(a.Issues, InvariantIssue{Code: "mapping-owner", Entity: key, Message: "page mapping does not belong to the process"})
		} else if mapping.Kind != p.Kind || mapping.PageSize != p.Bytes {
			a.Issues = append(a.Issues, InvariantIssue{Code: "page-shape", Entity: key, Message: "page shape differs from mapping"})
		}
		if p.Charge != p.Bytes {
			a.Issues = append(a.Issues, InvariantIssue{Code: "page-charge", Entity: key, Message: "page charge differs from bytes", Repairable: true})
		}
		charge := ChargeKey{Node: p.Node, Kind: p.Kind}
		u := a.Usage[charge]
		u.Used += p.Bytes
		a.Usage[charge] = u
		a.ProcessBytes[p.ID.ProcessID] += p.Bytes
		a.ProcessCharges[p.ID.ProcessID] += p.Charge
	}
	for key, usage := range a.Usage {
		n, ok := t.Nodes[key.Node]
		if !ok {
			a.Issues = append(a.Issues, InvariantIssue{Code: "usage-node", Entity: fmt.Sprintf("%d/%s", key.Node, key.Kind), Message: "usage refers to an unknown node"})
			continue
		}
		if usage.Used+usage.Reserved > n.Capacity[key.Kind] {
			a.Issues = append(a.Issues, InvariantIssue{Code: "capacity", Entity: fmt.Sprintf("%d/%s", key.Node, key.Kind), Message: fmt.Sprintf("used %d plus reserved %d exceeds capacity %d", usage.Used, usage.Reserved, n.Capacity[key.Kind])})
		}
	}
	for id, b := range s.Batches {
		if b.ProcessID == "" || len(b.Moves) == 0 && b.State != BatchCompleted && b.State != BatchCancelled {
			a.Issues = append(a.Issues, InvariantIssue{Code: "batch-empty", Entity: id, Message: "active batch contains no moves", Repairable: true})
		}
		if b.Cursor < 0 || b.Cursor > len(b.Moves) {
			a.Issues = append(a.Issues, InvariantIssue{Code: "batch-cursor", Entity: id, Message: "batch cursor is outside move range"})
		}
		var moved uint64
		for i, m := range b.Moves {
			if m.Page.ProcessID != b.ProcessID {
				a.Issues = append(a.Issues, InvariantIssue{Code: "batch-owner", Entity: fmt.Sprintf("%s/%d", id, i), Message: "move page belongs to another process"})
			}
			if m.Status == "done" {
				moved += m.Bytes
				if p, ok := s.Pages[m.Page.String()]; !ok || p.Node != m.To || p.LastBatch != id {
					a.Issues = append(a.Issues, InvariantIssue{Code: "batch-commit", Entity: fmt.Sprintf("%s/%d", id, i), Message: "done move is not reflected by the page"})
				}
			}
		}
		if moved != b.MovedBytes {
			a.Issues = append(a.Issues, InvariantIssue{Code: "batch-bytes", Entity: id, Message: fmt.Sprintf("done move bytes %d differ from batch total %d", moved, b.MovedBytes), Repairable: true})
		}
		if b.State != BatchCompleted && b.State != BatchCancelled && b.State != BatchFailed {
			a.IncompleteBatches = append(a.IncompleteBatches, id)
		}
	}
	sort.Strings(a.IncompleteBatches)
	sort.Strings(a.ExpiredReservations)
	if len(s.Groups) > 0 {
		for id, g := range s.Groups {
			huge, ok := s.Pages[g.Page.String()]
			if !ok {
				a.Issues = append(a.Issues, InvariantIssue{Code: "group-page", Entity: id, Message: "promotion group has no resident huge page"})
			} else {
				if huge.Kind != topology.Huge || huge.Bytes != g.Bytes || huge.Node != g.Node {
					a.Issues = append(a.Issues, InvariantIssue{Code: "group-shape", Entity: id, Message: "promotion group huge page shape is inconsistent"})
				}
				if huge.Charge != huge.Bytes {
					a.Issues = append(a.Issues, InvariantIssue{Code: "group-charge", Entity: id, Message: "promotion huge page charge differs from bytes", Repairable: true})
				}
			}
			if uint64(len(g.Members)) == 0 || g.BasePageSize == 0 || uint64(len(g.Members))*g.BasePageSize != g.Bytes {
				a.Issues = append(a.Issues, InvariantIssue{Code: "group-bytes", Entity: id, Message: "promotion group member bytes do not add up"})
			}
			for _, m := range g.Members {
				if _, ok := s.Pages[m.String()]; ok {
					a.Issues = append(a.Issues, InvariantIssue{Code: "group-member-live", Entity: m.String(), Message: "retired base page still resides in the ledger"})
				}
				if m.ProcessID != g.ProcessID || m.MappingID != g.MappingID {
					a.Issues = append(a.Issues, InvariantIssue{Code: "group-owner", Entity: m.String(), Message: "promotion member belongs to another mapping"})
				}
			}
		}
	}
	sort.Slice(a.Issues, func(i, j int) bool {
		if a.Issues[i].Code != a.Issues[j].Code {
			return a.Issues[i].Code < a.Issues[j].Code
		}
		return a.Issues[i].Entity < a.Issues[j].Entity
	})
	return a
}

type BillingRow struct {
	ProcessID string                               `json:"process_id"`
	ByNode    map[int]map[topology.PageKind]uint64 `json:"by_node"`
	Total     uint64                               `json:"total"`
}

func (s *Store) Billing() []BillingRow {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows := map[string]*BillingRow{}
	for _, p := range s.Pages {
		row := rows[p.ID.ProcessID]
		if row == nil {
			row = &BillingRow{ProcessID: p.ID.ProcessID, ByNode: map[int]map[topology.PageKind]uint64{}}
			rows[p.ID.ProcessID] = row
		}
		if row.ByNode[p.Node] == nil {
			row.ByNode[p.Node] = map[topology.PageKind]uint64{}
		}
		row.ByNode[p.Node][p.Kind] += p.Charge
		row.Total += p.Charge
	}
	out := make([]BillingRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProcessID < out[j].ProcessID })
	return out
}
