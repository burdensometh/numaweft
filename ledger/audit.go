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
	for id, sw := range s.Swaps {
		for i, st := range sw.Steps {
			if st.Page.String() != sw.PageA.String() && st.Page.String() != sw.PageB.String() {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-step-owner", Entity: fmt.Sprintf("%s/%d", id, i), Message: "swap step references a page outside the pair"})
			}
			if st.Done && st.OperationID == "" {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-step-id", Entity: fmt.Sprintf("%s/%d", id, i), Message: "done swap step has no operation id"})
			}
		}
		pa, paOK := s.Pages[sw.PageA.String()]
		pb, pbOK := s.Pages[sw.PageB.String()]
		if sw.State == SwapCommitted {
			if !paOK || !pbOK {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-commit", Entity: id, Message: "committed swap page is missing"})
				continue
			}
			if pa.Node != sw.NodeB || pb.Node != sw.NodeA {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-commit", Entity: id, Message: fmt.Sprintf("committed swap residencies wrong: A node=%d want %d, B node=%d want %d", pa.Node, sw.NodeB, pb.Node, sw.NodeA)})
			}
			for i, st := range sw.Steps {
				if !st.Done {
					a.Issues = append(a.Issues, InvariantIssue{Code: "swap-commit", Entity: fmt.Sprintf("%s/%d", id, i), Message: "committed swap has an incomplete step"})
				}
			}
		} else if sw.State != SwapAborted {
			// Before the single commit point the ledger must still describe the
			// original pair on both sides: no one-sided partial flip.
			if paOK && pa.Node != sw.NodeA {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-partial-commit", Entity: id, Message: fmt.Sprintf("non-committed swap moved page A to node %d (original %d)", pa.Node, sw.NodeA), Repairable: true})
			}
			if pbOK && pb.Node != sw.NodeB {
				a.Issues = append(a.Issues, InvariantIssue{Code: "swap-partial-commit", Entity: id, Message: fmt.Sprintf("non-committed swap moved page B to node %d (original %d)", pb.Node, sw.NodeB), Repairable: true})
			}
			a.IncompleteBatches = append(a.IncompleteBatches, "swap:"+id)
		}
	}
	sort.Strings(a.IncompleteBatches)
	sort.Strings(a.ExpiredReservations)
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
