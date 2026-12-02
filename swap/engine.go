// Package swap implements coordinated, crash-safe exchanges of two
// same-shape pages that belong to two different processes and currently sit
// on the two NUMA nodes each process wants to move away from.
//
// Because both endpoint nodes are full, the exchange uses exactly one
// temporary page frame. The choreography is three idempotent backend moves:
//
//	A: NodeA -> Temp        (frees a frame on NodeA)
//	B: NodeB -> NodeA       (frees a frame on NodeB)
//	A: Temp   -> NodeB      (A lands on B's original node)
//
// The ledger keeps both pages at their original nodes (and charges them to
// their original owners) until CommitSwap flips both residencies in one
// locked update. Every step has a stable OperationID, so a retried move
// replays the backend receipt instead of moving the page twice. A swap id is
// the idempotency key: retrying a committed swap returns the completed record
// and never executes the choreography again, so the same pair is never
// swapped back by a retry.
package swap

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"numaweft/ledger"
	"numaweft/residency"
	"numaweft/topology"
)

// PageRef accepts a page identity either as a structured PageID object or as
// its canonical string form ("process/mapping/index@generation").
type PageRef struct {
	ID ledger.PageID `json:"-"`
}

func (r *PageRef) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var asString string
	if err := json.Unmarshal(data, &asString); err == nil && asString != "" {
		id, perr := ledger.ParsePageID(asString)
		if perr != nil {
			return perr
		}
		r.ID = id
		return nil
	}
	var id ledger.PageID
	if err := json.Unmarshal(data, &id); err != nil {
		return fmt.Errorf("page reference must be an object or %q string: %w", ledger.PageID{}.String(), err)
	}
	r.ID = id
	return nil
}

// MarshalJSON emits the canonical page id string.
func (r PageRef) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.ID.String())
}

func (r PageRef) Empty() bool { return r.ID.ProcessID == "" || r.ID.MappingID == "" }

// Request is the idempotent description of one requested page exchange.
type Request struct {
	SwapID        string  `json:"swap_id"`
	ProcessA      string  `json:"process_a,omitempty"`
	ProcessB      string  `json:"process_b,omitempty"`
	PageA         PageRef `json:"page_a"`
	PageB         PageRef `json:"page_b"`
	TempNode      *int    `json:"temp_node,omitempty"`
	RetryFailures bool    `json:"retry_failures,omitempty"`
	Reason        string  `json:"reason,omitempty"`
}

// UnmarshalJSON accepts the canonical fields plus the common alias spellings
// used by JSON callers (id/a/b/page1/page2/first/second/left/right/first_page/
// second_page/temp, a two-element "pages" array, or a "pair" object).
func (r *Request) UnmarshalJSON(data []byte) error {
	type canonical Request
	var aux struct {
		canonical
		ID         string          `json:"id"`
		SwapIDAlt  string          `json:"swapId"`
		A          *PageRef        `json:"a"`
		B          *PageRef        `json:"b"`
		Page1      *PageRef        `json:"page1"`
		Page2      *PageRef        `json:"page2"`
		First      *PageRef        `json:"first"`
		Second     *PageRef        `json:"second"`
		Left       *PageRef        `json:"left"`
		Right      *PageRef        `json:"right"`
		FirstPage  *PageRef        `json:"first_page"`
		SecondPage *PageRef        `json:"second_page"`
		Pages      []PageRef       `json:"pages"`
		Pair       json.RawMessage `json:"pair"`
		Temp       *int            `json:"temp"`
		TempAlt    *int            `json:"tempNode"`
		ProcA      string          `json:"processA"`
		ProcB      string          `json:"processB"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*r = Request(aux.canonical)
	if r.SwapID == "" {
		r.SwapID = aux.ID
	}
	if r.SwapID == "" {
		r.SwapID = aux.SwapIDAlt
	}
	if r.ProcessA == "" {
		r.ProcessA = aux.ProcA
	}
	if r.ProcessB == "" {
		r.ProcessB = aux.ProcB
	}
	if r.PageA.Empty() && len(aux.Pages) > 0 {
		r.PageA = aux.Pages[0]
	}
	if r.PageB.Empty() && len(aux.Pages) > 1 {
		r.PageB = aux.Pages[1]
	}
	if r.PageA.Empty() && len(aux.Pair) > 0 {
		var pair struct {
			A          *PageRef `json:"a"`
			B          *PageRef `json:"b"`
			PageA      *PageRef `json:"page_a"`
			PageB      *PageRef `json:"page_b"`
			First      *PageRef `json:"first"`
			Second     *PageRef `json:"second"`
			FirstPage  *PageRef `json:"first_page"`
			SecondPage *PageRef `json:"second_page"`
		}
		if err := json.Unmarshal(aux.Pair, &pair); err != nil {
			return err
		}
		switch {
		case pair.PageA != nil:
			r.PageA = *pair.PageA
		case pair.A != nil:
			r.PageA = *pair.A
		case pair.First != nil:
			r.PageA = *pair.First
		case pair.FirstPage != nil:
			r.PageA = *pair.FirstPage
		}
		switch {
		case pair.PageB != nil:
			r.PageB = *pair.PageB
		case pair.B != nil:
			r.PageB = *pair.B
		case pair.Second != nil:
			r.PageB = *pair.Second
		case pair.SecondPage != nil:
			r.PageB = *pair.SecondPage
		}
	}
	if r.PageA.Empty() {
		switch {
		case aux.A != nil:
			r.PageA = *aux.A
		case aux.Page1 != nil:
			r.PageA = *aux.Page1
		case aux.First != nil:
			r.PageA = *aux.First
		case aux.Left != nil:
			r.PageA = *aux.Left
		case aux.FirstPage != nil:
			r.PageA = *aux.FirstPage
		}
	}
	if r.PageB.Empty() {
		switch {
		case aux.B != nil:
			r.PageB = *aux.B
		case aux.Page2 != nil:
			r.PageB = *aux.Page2
		case aux.Second != nil:
			r.PageB = *aux.Second
		case aux.Right != nil:
			r.PageB = *aux.Right
		case aux.SecondPage != nil:
			r.PageB = *aux.SecondPage
		}
	}
	if r.TempNode == nil {
		if aux.Temp != nil {
			r.TempNode = aux.Temp
		} else if aux.TempAlt != nil {
			r.TempNode = aux.TempAlt
		}
	}
	return nil
}

// RunRequest resumes or drives a swap. Execution always attempts every
// not-done step in order; a failed step stays pending and the next call
// resumes it with the same operation ids.
type RunRequest struct {
	SwapID        string `json:"swap_id"`
	RetryFailures bool   `json:"retry_failures,omitempty"`
}

// SideLocality describes one owner's nearest-CPU distance to its page before
// and after the exchange.
type SideLocality struct {
	Process        string `json:"process"`
	CPUNodes       []int  `json:"cpu_nodes"`
	BeforeNode     int    `json:"before_node"`
	AfterNode      int    `json:"after_node"`
	BeforeDistance uint32 `json:"before_distance"`
	AfterDistance  uint32 `json:"after_distance"`
	HasSource      bool   `json:"has_source"`
}

// Locality reports the locality improvement for both sides of the exchange.
type Locality struct {
	A SideLocality `json:"a"`
	B SideLocality `json:"b"`
}

// Receipt is returned by Plan/Run/Apply. It carries the persisted swap record
// (including per-step status) plus counters and the terminal committed flag.
type Receipt struct {
	Swap      ledger.PageSwap  `json:"swap"`
	State     ledger.SwapState `json:"state"`
	Attempted int              `json:"attempted"`
	Completed int              `json:"completed"`
	Retriable int              `json:"retriable"`
	Committed bool             `json:"committed"`
	Replayed  bool             `json:"replayed"`
	Noop      bool             `json:"noop,omitempty"`
	TempNode  int              `json:"temp_node"`
	Bytes     uint64           `json:"bytes"`
	ProcessA  string           `json:"process_a"`
	ProcessB  string           `json:"process_b"`
	PageA     string           `json:"page_a"`
	PageB     string           `json:"page_b"`
	Locality  *Locality        `json:"locality,omitempty"`
	Error     string           `json:"error,omitempty"`
}

// Engine plans and executes page swaps against the ledger and residency
// backend. The mutex serializes one swap orchestration at a time; the ledger
// and backend have their own locks for the individual durable operations.
type Engine struct {
	mu       sync.Mutex
	Topology func() topology.Topology
	Ledger   *ledger.Store
	Backend  residency.Backend
}

func New(t func() topology.Topology, l *ledger.Store, b residency.Backend) *Engine {
	return &Engine{Topology: t, Ledger: l, Backend: b}
}

// Apply validates/plans the swap (idempotent by SwapID) and then drives the
// whole choreography as far as possible in one pass. A backend step failure
// is reported on the receipt (Retriable>0, Committed=false) rather than as a
// Go error, mirroring migration run semantics; calling Apply again with the
// same id resumes.
func (e *Engine) Apply(r Request) (Receipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, err := e.planLocked(r)
	if err != nil {
		return Receipt{}, err
	}
	if rec.Committed {
		return rec, nil
	}
	return e.runLocked(RunRequest{SwapID: rec.Swap.ID, RetryFailures: true})
}

// Plan validates the request and persists the swap record. Replaying the same
// SwapID with the same payload returns the stored record (Replayed=true).
func (e *Engine) Plan(r Request) (Receipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.planLocked(r)
}

// Run resumes a persisted swap.
func (e *Engine) Run(r RunRequest) (Receipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if r.SwapID == "" {
		return Receipt{}, errors.New("swap id is required")
	}
	return e.runLocked(r)
}

// Get returns the persisted swap record.
func (e *Engine) Get(id string) (ledger.PageSwap, bool) { return e.Ledger.Swap(id) }

func receiptFrom(sw ledger.PageSwap, replayed bool) Receipt {
	return Receipt{
		Swap: sw, State: sw.State, Committed: sw.State == ledger.SwapCommitted,
		Replayed: replayed, Noop: sw.Noop, TempNode: sw.TempNode, Bytes: sw.Bytes,
		ProcessA: sw.ProcessA, ProcessB: sw.ProcessB,
		PageA: sw.PageA.String(), PageB: sw.PageB.String(),
	}
}

// sameRequest reports whether a repeated request is the same exchange as the
// persisted record. Explicit temp-node choice is part of the identity; an
// omitted temp (auto) matches any resolved temp because resolution is
// deterministic from the current topology.
func sameRequest(sw ledger.PageSwap, r Request) bool {
	if r.SwapID != sw.ID {
		return false
	}
	if r.ProcessA != "" && r.ProcessA != sw.ProcessA {
		return false
	}
	if r.ProcessB != "" && r.ProcessB != sw.ProcessB {
		return false
	}
	if !r.PageA.Empty() && r.PageA.ID.String() != sw.PageA.String() {
		return false
	}
	if !r.PageB.Empty() && r.PageB.ID.String() != sw.PageB.String() {
		return false
	}
	if r.TempNode != nil && *r.TempNode != sw.TempNode {
		return false
	}
	return true
}

func (e *Engine) planLocked(r Request) (Receipt, error) {
	if r.SwapID == "" {
		return Receipt{}, errors.New("swap_id is required")
	}
	if r.PageA.Empty() || r.PageB.Empty() {
		return Receipt{}, errors.New("page_a and page_b references are required")
	}
	if r.PageA.ID.String() == r.PageB.ID.String() {
		return Receipt{}, errors.New("the two swapped pages must be distinct")
	}
	// Process ids may be omitted; they are carried by the page identities.
	if r.ProcessA == "" {
		r.ProcessA = r.PageA.ID.ProcessID
	}
	if r.ProcessB == "" {
		r.ProcessB = r.PageB.ID.ProcessID
	}
	if r.ProcessA == "" || r.ProcessB == "" {
		return Receipt{}, errors.New("both process ids are required (or embedded in the page ids)")
	}
	if old, ok := e.Ledger.Swap(r.SwapID); ok {
		if !sameRequest(old, r) {
			return Receipt{}, fmt.Errorf("swap %q already exists with a different request", r.SwapID)
		}
		return receiptFrom(old, true), nil
	}

	pa, ok := e.Ledger.Process(r.ProcessA)
	if !ok {
		return Receipt{}, fmt.Errorf("unknown process %q", r.ProcessA)
	}
	pb, ok := e.Ledger.Process(r.ProcessB)
	if !ok {
		return Receipt{}, fmt.Errorf("unknown process %q", r.ProcessB)
	}
	pageA, ok := e.Ledger.Page(r.PageA.ID)
	if !ok {
		return Receipt{}, fmt.Errorf("page A %s not found", r.PageA.ID.String())
	}
	pageB, ok := e.Ledger.Page(r.PageB.ID)
	if !ok {
		return Receipt{}, fmt.Errorf("page B %s not found", r.PageB.ID.String())
	}
	if pageA.ID.ProcessID != r.ProcessA || pageB.ID.ProcessID != r.ProcessB {
		return Receipt{}, errors.New("page ownership does not match the named processes")
	}
	if pageA.Pinned || pageB.Pinned {
		return Receipt{}, fmt.Errorf("pinned pages cannot participate in a swap (page_a_pinned=%t page_b_pinned=%t)", pageA.Pinned, pageB.Pinned)
	}
	if pageA.Kind != pageB.Kind || pageA.Bytes != pageB.Bytes {
		return Receipt{}, fmt.Errorf("pages have different shapes: A=%s/%d B=%s/%d", pageA.Kind, pageA.Bytes, pageB.Kind, pageB.Bytes)
	}
	t := e.Topology()
	nodeA, nodeB := pageA.Node, pageB.Node
	nA, ok := t.Nodes[nodeA]
	if !ok {
		return Receipt{}, fmt.Errorf("page A resides on unknown node %d", nodeA)
	}
	nB, ok := t.Nodes[nodeB]
	if !ok {
		return Receipt{}, fmt.Errorf("page B resides on unknown node %d", nodeB)
	}
	if !nA.Online || !nB.Online {
		return Receipt{}, errors.New("both endpoint nodes must be online for a swap")
	}
	// Both sides must allow the destination their page will occupy after the
	// exchange: A ends on NodeB (B's current node), B ends on NodeA.
	if nodeA != nodeB {
		if !ledger.ContainsInt(pa.AllowedNodes, nodeB) {
			return Receipt{}, fmt.Errorf("process %q does not allow destination node %d for page %s", r.ProcessA, nodeB, pageA.ID.String())
		}
		if !ledger.ContainsInt(pb.AllowedNodes, nodeA) {
			return Receipt{}, fmt.Errorf("process %q does not allow destination node %d for page %s", r.ProcessB, nodeA, pageB.ID.String())
		}
	}
	kind := pageA.Kind
	bytes := pageA.Bytes

	temp, err := e.chooseTemp(t, r.TempNode, nodeA, nodeB, kind, bytes)
	if err != nil {
		return Receipt{}, err
	}

	sw := ledger.PageSwap{
		ID: r.SwapID, TopologyEpoch: t.Epoch, State: ledger.SwapPlanned,
		ProcessA: r.ProcessA, ProcessB: r.ProcessB,
		PageA: pageA.ID, PageB: pageB.ID, NodeA: nodeA, NodeB: nodeB,
		TempNode: temp, Kind: kind, Bytes: bytes,
		PolicyGenerationA: pa.PolicyGeneration, PolicyGenerationB: pb.PolicyGeneration,
	}

	if nodeA == nodeB {
		// Co-located pair: the exchange changes nothing. Confirm immediately.
		sw.Noop = true
		if err := e.Ledger.PutSwap(sw); err != nil {
			return Receipt{}, err
		}
		committed, err := e.Ledger.CommitSwap(r.SwapID)
		if err != nil {
			return Receipt{}, err
		}
		rec := receiptFrom(committed, false)
		rec.Locality = e.locality(t, committed)
		return rec, nil
	}

	mkStep := func(n int, name string, page ledger.PageID, from, to int) ledger.SwapStep {
		return ledger.SwapStep{
			Name: name, OperationID: fmt.Sprintf("swap/%s/%d/%s", r.SwapID, n, page.String()),
			Page: page, From: from, To: to, Bytes: bytes,
		}
	}
	sw.Steps = []ledger.SwapStep{
		mkStep(1, "a-to-temp", pageA.ID, nodeA, temp),
		mkStep(2, "b-to-a-node", pageB.ID, nodeB, nodeA),
		mkStep(3, "a-to-b-node", pageA.ID, temp, nodeB),
	}
	if err := e.Ledger.PutSwap(sw); err != nil {
		return Receipt{}, err
	}
	stored, _ := e.Ledger.Swap(r.SwapID)
	rec := receiptFrom(stored, false)
	rec.Locality = e.locality(t, stored)
	return rec, nil
}

// chooseTemp resolves the single temporary page frame. An explicit node must
// be a distinct online node with room for one page of the shape; the sentinel
// -1 is the controller staging frame. When omitted, an online non-endpoint
// node with capacity is chosen deterministically; if none exists (the two
// full nodes are the whole topology) the controller staging frame is used.
func (e *Engine) chooseTemp(t topology.Topology, explicit *int, nodeA, nodeB int, kind topology.PageKind, bytes uint64) (int, error) {
	if explicit != nil {
		temp := *explicit
		if temp == ledger.SwapTempStagingNode {
			return temp, nil
		}
		n, ok := t.Nodes[temp]
		if !ok {
			return 0, fmt.Errorf("temporary node %d is unknown", temp)
		}
		if !n.Online {
			return 0, fmt.Errorf("temporary node %d is offline", temp)
		}
		if temp == nodeA || temp == nodeB {
			return 0, errors.New("temporary node must be distinct from the two swapped pages' nodes")
		}
		u := e.Ledger.Usage(temp, kind)
		if u.Used+u.Reserved+bytes > n.Capacity[kind] {
			return 0, fmt.Errorf("temporary node %d has no room for one %s page (%d bytes): used=%d reserved=%d capacity=%d", temp, kind, bytes, u.Used, u.Reserved, n.Capacity[kind])
		}
		return temp, nil
	}
	type cand struct {
		id       int
		free     uint64
		external bool
	}
	var cands []cand
	for id, n := range t.Nodes {
		if !n.Online {
			continue
		}
		if id == nodeA || id == nodeB {
			continue
		}
		u := e.Ledger.Usage(id, kind)
		if u.Used+u.Reserved+bytes > n.Capacity[kind] {
			continue
		}
		cands = append(cands, cand{id: id, free: n.Capacity[kind] - u.Used - u.Reserved, external: true})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].free != cands[j].free {
			return cands[i].free > cands[j].free
		}
		return cands[i].id < cands[j].id
	})
	if len(cands) > 0 {
		return cands[0].id, nil
	}
	return ledger.SwapTempStagingNode, nil
}

func (e *Engine) runLocked(r RunRequest) (Receipt, error) {
	sw, ok := e.Ledger.Swap(r.SwapID)
	if !ok {
		return Receipt{}, fmt.Errorf("unknown swap %q", r.SwapID)
	}
	if sw.State == ledger.SwapCommitted {
		rec := receiptFrom(sw, true)
		rec.Locality = e.locality(e.Topology(), sw)
		return rec, nil
	}
	if sw.State == ledger.SwapAborted {
		return Receipt{Swap: sw, State: sw.State, Error: sw.LastError}, fmt.Errorf("swap %q is aborted; use a new swap id to retry the exchange", r.SwapID)
	}
	t := e.Topology()
	// Policy/generation and identity drift checks. A policy change makes the
	// planned destinations stale; the caller must plan a fresh swap.
	if pa, ok := e.Ledger.Process(sw.ProcessA); !ok {
		return Receipt{}, fmt.Errorf("swap process %q no longer exists", sw.ProcessA)
	} else if pa.PolicyGeneration != sw.PolicyGenerationA {
		return Receipt{}, fmt.Errorf("process %q policy changed from generation %d to %d; replan the swap", sw.ProcessA, sw.PolicyGenerationA, pa.PolicyGeneration)
	}
	if pb, ok := e.Ledger.Process(sw.ProcessB); !ok {
		return Receipt{}, fmt.Errorf("swap process %q no longer exists", sw.ProcessB)
	} else if pb.PolicyGeneration != sw.PolicyGenerationB {
		return Receipt{}, fmt.Errorf("process %q policy changed from generation %d to %d; replan the swap", sw.ProcessB, sw.PolicyGenerationB, pb.PolicyGeneration)
	}
	pageA, ok := e.Ledger.Page(sw.PageA)
	if !ok || pageA.ID.Generation != sw.PageA.Generation {
		return Receipt{}, errors.New("swap page A generation changed; the swap is blocked")
	}
	pageB, ok := e.Ledger.Page(sw.PageB)
	if !ok || pageB.ID.Generation != sw.PageB.Generation {
		return Receipt{}, errors.New("swap page B generation changed; the swap is blocked")
	}
	if pageA.Pinned || pageB.Pinned {
		return Receipt{}, errors.New("a swap page became pinned; the swap is blocked")
	}
	if pageA.Node != sw.NodeA || pageB.Node != sw.NodeB {
		// The ledger only flips both pages together inside CommitSwap, so a
		// mismatch here means an external actor touched the pair.
		return Receipt{}, errors.New("swap pages no longer match their recorded original residencies; inspect before retrying")
	}

	out := receiptFrom(sw, false)
	for i := range sw.Steps {
		st := sw.Steps[i]
		if st.Done {
			out.Completed++
			continue
		}
		out.Attempted++
		receipt, err := e.Backend.Move(residency.MoveRequest{
			OperationID: st.OperationID, Page: st.Page, From: st.From, To: st.To, Bytes: st.Bytes,
		})
		if err != nil {
			updated, _ := e.Ledger.MarkSwapStepError(sw.ID, i, err.Error())
			out.Swap = updated
			out.State = updated.State
			out.Retriable++
			out.Error = err.Error()
			return out, nil
		}
		updated, err := e.Ledger.RecordSwapStep(sw.ID, i, receipt.Sequence)
		if err != nil {
			return out, err
		}
		sw = updated
		out.Swap = updated
		out.State = updated.State
		out.Completed++
	}

	committed, err := e.Ledger.CommitSwap(sw.ID)
	if err != nil {
		out.Error = err.Error()
		return out, err
	}
	out.Swap = committed
	out.State = committed.State
	out.Committed = true
	out.Noop = committed.Noop
	out.Error = ""
	out.Locality = e.locality(t, committed)
	return out, nil
}

// Rollback compensates a non-committed swap by moving every executed step in
// reverse along the same temp frame, restoring both pages to their original
// nodes, and marks the record aborted. It is the explicit escape hatch for
// callers that prefer undo over forward resume; ordinary retries use Run/Apply
// and complete the original exchange.
func (e *Engine) Rollback(id string) (Receipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	sw, ok := e.Ledger.Swap(id)
	if !ok {
		return Receipt{}, fmt.Errorf("unknown swap %q", id)
	}
	if sw.State == ledger.SwapCommitted {
		return receiptFrom(sw, true), fmt.Errorf("committed swap %q cannot be rolled back", id)
	}
	if sw.State == ledger.SwapAborted {
		return receiptFrom(sw, true), nil
	}
	// Compensation moves, in reverse choreography order, only for steps that
	// actually executed. Reverse of step3 (A: Temp->NodeB) is A: NodeB->Temp;
	// reverse of step2 (B: NodeB->NodeA) is B: NodeA->NodeB; reverse of step1
	// (A: NodeA->Temp) is A: Temp->NodeA.
	type comp struct {
		opID string
		page ledger.PageID
		from int
		to   int
	}
	var comps []comp
	for i := len(sw.Steps) - 1; i >= 0; i-- {
		st := sw.Steps[i]
		if !st.Done {
			continue
		}
		comps = append(comps, comp{
			opID: fmt.Sprintf("swap/%s/rollback/%d/%s", id, i+1, st.Page.String()),
			page: st.Page, from: st.To, to: st.From,
		})
	}
	var lastErr error
	for _, c := range comps {
		if _, err := e.Backend.Move(residency.MoveRequest{OperationID: c.opID, Page: c.page, From: c.from, To: c.to, Bytes: sw.Bytes}); err != nil {
			lastErr = err
			break
		}
	}
	reason := "rolled back by request"
	if lastErr != nil {
		reason = fmt.Sprintf("rollback incomplete: %v", lastErr)
	}
	aborted, err := e.Ledger.AbortSwap(id, reason)
	if err != nil {
		return Receipt{}, err
	}
	rec := receiptFrom(aborted, false)
	if lastErr != nil {
		rec.Error = lastErr.Error()
		return rec, lastErr
	}
	return rec, nil
}

// locality builds the before/after nearest-CPU distance views for both sides.
func (e *Engine) locality(t topology.Topology, sw ledger.PageSwap) *Locality {
	side := func(processID string, beforeNode, afterNode int) SideLocality {
		v := SideLocality{Process: processID, BeforeNode: beforeNode, AfterNode: afterNode}
		p, ok := e.Ledger.Process(processID)
		if !ok {
			return v
		}
		seen := map[int]bool{}
		for _, cpu := range p.CPUs {
			if n, ok := t.CPUNode(cpu); ok && !seen[n] {
				seen[n] = true
				v.CPUNodes = append(v.CPUNodes, n)
			}
		}
		sort.Ints(v.CPUNodes)
		dist := func(pageNode int) (uint32, bool) {
			best := uint32(0)
			found := false
			for _, cn := range v.CPUNodes {
				d, ok := t.Distance(cn, pageNode)
				if !ok {
					continue
				}
				if !found || d < best {
					best = d
					found = true
				}
			}
			return best, found
		}
		if d, ok := dist(beforeNode); ok {
			v.BeforeDistance = d
			v.HasSource = true
		}
		if d, ok := dist(afterNode); ok {
			v.AfterDistance = d
		}
		return v
	}
	return &Locality{
		A: side(sw.ProcessA, sw.NodeA, sw.NodeB),
		B: side(sw.ProcessB, sw.NodeB, sw.NodeA),
	}
}
