package verify

import (
	"fmt"
	"sort"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

type Severity string

const (
	Error   Severity = "error"
	Warning Severity = "warning"
	Info    Severity = "info"
)

type Issue struct {
	Code      string   `json:"code"`
	Severity  Severity `json:"severity"`
	ProcessID string   `json:"process_id,omitempty"`
	Page      string   `json:"page,omitempty"`
	Message   string   `json:"message"`
	Expected  any      `json:"expected,omitempty"`
	Observed  any      `json:"observed,omitempty"`
}
type Report struct {
	Healthy             bool           `json:"healthy"`
	LedgerGeneration    uint64         `json:"ledger_generation"`
	TopologyFingerprint string         `json:"topology_fingerprint"`
	LedgerBytes         uint64         `json:"ledger_bytes"`
	ObservedBytes       uint64         `json:"observed_bytes"`
	ChargedBytes        uint64         `json:"charged_bytes"`
	Issues              []Issue        `json:"issues"`
	Counts              map[string]int `json:"counts"`
}

func Run(t topology.Topology, s *ledger.Store, b residency.Backend, processID string) Report {
	r := Report{Healthy: true, LedgerGeneration: s.Generation, TopologyFingerprint: t.Fingerprint(), Counts: map[string]int{}}
	pages := s.AllPages()
	observed := b.Observe(processID)
	obs := map[string]residency.Observation{}
	for _, o := range observed {
		key := o.Page.String()
		if prior, ok := obs[key]; ok {
			r.add(Issue{Code: "duplicate-observation", Severity: Error, ProcessID: o.Page.ProcessID, Page: key, Message: "backend returned the page more than once", Observed: []uint64{prior.Sequence, o.Sequence}})
		}
		obs[key] = o
		r.ObservedBytes += o.Bytes
	}
	usage := map[ledger.ChargeKey]uint64{}
	for _, p := range pages {
		if processID != "" && p.ID.ProcessID != processID {
			continue
		}
		key := p.ID.String()
		r.LedgerBytes += p.Bytes
		r.ChargedBytes += p.Charge
		usage[ledger.ChargeKey{Node: p.Node, Kind: p.Kind}] += p.Bytes
		o, ok := obs[key]
		if !ok {
			r.add(Issue{Code: "missing-residency", Severity: Error, ProcessID: p.ID.ProcessID, Page: key, Message: "ledger page is absent from the residency backend", Expected: p.Node})
			continue
		}
		if o.Node != p.Node {
			r.add(Issue{Code: "node-drift", Severity: Error, ProcessID: p.ID.ProcessID, Page: key, Message: "ledger and observed residency disagree", Expected: p.Node, Observed: o.Node})
		}
		if o.Bytes != p.Bytes || o.Kind != p.Kind {
			r.add(Issue{Code: "shape-drift", Severity: Error, ProcessID: p.ID.ProcessID, Page: key, Message: "page kind or byte size changed", Expected: fmt.Sprintf("%s/%d", p.Kind, p.Bytes), Observed: fmt.Sprintf("%s/%d", o.Kind, o.Bytes)})
		}
		if p.Charge != p.Bytes {
			r.add(Issue{Code: "charge-drift", Severity: Error, ProcessID: p.ID.ProcessID, Page: key, Message: "page charge does not equal committed bytes", Expected: p.Bytes, Observed: p.Charge})
		}
		delete(obs, key)
	}
	for key, o := range obs {
		r.add(Issue{Code: "orphan-residency", Severity: Error, ProcessID: o.Page.ProcessID, Page: key, Message: "backend page has no ledger owner", Observed: o.Node})
	}
	for key, used := range usage {
		n, ok := t.Nodes[key.Node]
		if !ok {
			r.add(Issue{Code: "unknown-node", Severity: Error, Message: fmt.Sprintf("ledger charges unknown node %d", key.Node), Observed: used})
			continue
		}
		if used > n.Capacity[key.Kind] {
			r.add(Issue{Code: "capacity-exceeded", Severity: Error, Message: fmt.Sprintf("node %d %s capacity exceeded", key.Node, key.Kind), Expected: n.Capacity[key.Kind], Observed: used})
		}
	}
	for _, g := range s.AllGroups() {
		if processID != "" && g.ProcessID != processID {
			continue
		}
		huge, ok := s.Page(g.Page)
		if !ok {
			r.add(Issue{Code: "group-page-missing", Severity: Error, ProcessID: g.ProcessID, Page: g.Page.String(), Message: "promotion group has no resident huge page", Expected: g.Bytes})
			continue
		}
		if huge.Kind != topology.Huge || huge.Bytes != g.Bytes || huge.Node != g.Node {
			r.add(Issue{Code: "group-shape", Severity: Error, ProcessID: g.ProcessID, Page: g.Page.String(), Message: "promotion huge page shape differs from its group", Expected: fmt.Sprintf("%s/%d/%d", topology.Huge, g.Bytes, g.Node), Observed: fmt.Sprintf("%s/%d/%d", huge.Kind, huge.Bytes, huge.Node)})
		}
		var memberBytes uint64
		for _, m := range g.Members {
			if _, live := s.Page(m); live {
				r.add(Issue{Code: "group-member-live", Severity: Error, ProcessID: g.ProcessID, Page: m.String(), Message: "retired base page is still resident"})
			}
			memberBytes += g.BasePageSize
		}
		if memberBytes != g.Bytes {
			r.add(Issue{Code: "group-accounting", Severity: Error, ProcessID: g.ProcessID, Page: g.Page.String(), Message: "promotion group member bytes do not match the huge size", Expected: g.Bytes, Observed: memberBytes})
		}
	}
	if r.LedgerBytes != r.ObservedBytes {
		r.add(Issue{Code: "byte-total", Severity: Error, Message: "ledger and observed byte totals differ", Expected: r.LedgerBytes, Observed: r.ObservedBytes})
	}
	if r.ChargedBytes != r.LedgerBytes {
		r.add(Issue{Code: "billing-total", Severity: Error, Message: "charged and committed byte totals differ", Expected: r.LedgerBytes, Observed: r.ChargedBytes})
	}
	sort.Slice(r.Issues, func(i, j int) bool {
		if r.Issues[i].Code != r.Issues[j].Code {
			return r.Issues[i].Code < r.Issues[j].Code
		}
		return r.Issues[i].Page < r.Issues[j].Page
	})
	return r
}
func (r *Report) add(i Issue) {
	r.Issues = append(r.Issues, i)
	r.Counts[i.Code]++
	if i.Severity == Error {
		r.Healthy = false
	}
}
