package ledger

import (
	"fmt"
	"sort"
	"time"

	"numaweft/topology"
)

type InvariantIssue struct {
	Code       string `json:"code"`
	Entity     string `json:"entity"`
	Message    string `json:"message"`
	Repairable bool   `json:"repairable"`
}

type Audit struct {
	Generation          uint64            `json:"generation"`
	Issues              []InvariantIssue  `json:"issues,omitempty"`
	Usage               []UsageRow        `json:"usage"`
	Capacity            []CapacityRow     `json:"capacity"`
	Quotes              []QuoteAudit      `json:"quotes"`
	ProcessBytes        map[string]uint64 `json:"process_bytes"`
	ProcessCharges      map[string]uint64 `json:"process_charges"`
	IncompleteBatches   []string          `json:"incomplete_batches,omitempty"`
	ExpiredReservations []string          `json:"expired_reservations,omitempty"`
	ExpiredQuotes       []string          `json:"expired_quotes,omitempty"`
}

// UsageRow is the JSON-serializable per node/page-kind usage. A struct-keyed
// map cannot be encoded by encoding/json, so usage is emitted as a
// deterministically ordered slice.
type UsageRow struct {
	Node     int               `json:"node"`
	Kind     topology.PageKind `json:"kind"`
	Used     uint64            `json:"used"`
	Reserved uint64            `json:"reserved"`
}

// CapacityRow separates the three capacity classes for every node/page-kind:
// Used is committed by real pages, Reserved is held by open quotes, Free is
// genuinely unclaimed capacity, and Held is the sum a new allocation must fit
// under (Used + Reserved).
type CapacityRow struct {
	Node     int               `json:"node"`
	Kind     topology.PageKind `json:"kind"`
	Capacity uint64            `json:"capacity"`
	Used     uint64            `json:"used"`
	Reserved uint64            `json:"reserved"`
	Held     uint64            `json:"held"`
	Free     uint64            `json:"free"`
}

// QuoteAudit is the auditable lifecycle view of a single quote. EffectiveState
// marks offered-but-past-deadline quotes as expired without mutating them.
type QuoteAudit struct {
	ID             string            `json:"id"`
	ProcessID      string            `json:"process_id"`
	Node           int               `json:"node"`
	Kind           topology.PageKind `json:"kind"`
	Bytes          uint64            `json:"bytes"`
	State          QuoteState        `json:"state"`
	EffectiveState QuoteState        `json:"effective_state"`
	ExpiresAt      time.Time         `json:"expires_at"`
	HoldsCapacity  bool              `json:"holds_capacity"`
	Purpose        string            `json:"purpose"`
	FulfilledAt    time.Time         `json:"fulfilled_at,omitempty"`
}

func (s *Store) Audit(t topology.Topology) Audit {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a := Audit{Generation: s.Generation, Usage: []UsageRow{}, Capacity: []CapacityRow{}, Quotes: []QuoteAudit{}, ProcessBytes: map[string]uint64{}, ProcessCharges: map[string]uint64{}}
	acc := map[ChargeKey]Usage{}
	now := s.Now()
	quoteIDs := make([]string, 0, len(s.Quotes))
	for id := range s.Quotes {
		quoteIDs = append(quoteIDs, id)
	}
	sort.Strings(quoteIDs)
	for _, id := range quoteIDs {
		q := s.Quotes[id]
		effective := q.EffectiveState(now)
		key := ChargeKey{Node: q.Node, Kind: q.Kind}
		u := acc[key]
		if q.HoldsCapacity(now) {
			u.Reserved += q.Bytes
		}
		acc[key] = u
		if effective == QuoteExpired {
			a.ExpiredQuotes = append(a.ExpiredQuotes, id)
		}
		if _, ok := s.Processes[q.ProcessID]; !ok {
			a.Issues = append(a.Issues, InvariantIssue{Code: "quote-owner", Entity: id, Message: "quote owner does not exist", Repairable: true})
		}
		if q.State == QuoteFulfilled && q.FulfillBytes != q.Bytes {
			a.Issues = append(a.Issues, InvariantIssue{Code: "quote-bytes", Entity: id, Message: "fulfilled quote byte total differs from offered bytes", Repairable: false})
		}
		a.Quotes = append(a.Quotes, QuoteAudit{ID: q.ID, ProcessID: q.ProcessID, Node: q.Node, Kind: q.Kind, Bytes: q.Bytes, State: q.State, EffectiveState: effective, ExpiresAt: q.ExpiresAt, HoldsCapacity: q.HoldsCapacity(now), Purpose: q.Purpose, FulfilledAt: q.FulfilledAt})
	}
	a.ExpiredReservations = append(a.ExpiredReservations, a.ExpiredQuotes...)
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
		u := acc[charge]
		u.Used += p.Bytes
		acc[charge] = u
		a.ProcessBytes[p.ID.ProcessID] += p.Bytes
		a.ProcessCharges[p.ID.ProcessID] += p.Charge
	}
	keys := make([]ChargeKey, 0, len(acc))
	for key := range acc {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Node != keys[j].Node {
			return keys[i].Node < keys[j].Node
		}
		return keys[i].Kind < keys[j].Kind
	})
	for _, key := range keys {
		usage := acc[key]
		a.Usage = append(a.Usage, UsageRow{Node: key.Node, Kind: key.Kind, Used: usage.Used, Reserved: usage.Reserved})
		n, ok := t.Nodes[key.Node]
		if !ok {
			a.Issues = append(a.Issues, InvariantIssue{Code: "usage-node", Entity: fmt.Sprintf("%d/%s", key.Node, key.Kind), Message: "usage refers to an unknown node"})
			continue
		}
		cap := n.Capacity[key.Kind]
		held := usage.Used + usage.Reserved
		row := CapacityRow{Node: key.Node, Kind: key.Kind, Capacity: cap, Used: usage.Used, Reserved: usage.Reserved, Held: held}
		if cap >= held {
			row.Free = cap - held
		}
		a.Capacity = append(a.Capacity, row)
		if held > cap {
			a.Issues = append(a.Issues, InvariantIssue{Code: "capacity", Entity: fmt.Sprintf("%d/%s", key.Node, key.Kind), Message: fmt.Sprintf("used %d plus reserved %d exceeds capacity %d", usage.Used, usage.Reserved, cap)})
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
	sort.Strings(a.ExpiredQuotes)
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
