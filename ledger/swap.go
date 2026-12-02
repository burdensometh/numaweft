package ledger

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"numaweft/topology"
)

// SwapState is the durable state machine of a coordinated two-process page
// exchange. The state only moves forward; a committed swap is terminal and
// every retry with the same swap id replays the completion instead of running
// the exchange (or its inverse) again.
type SwapState string

const (
	// SwapPlanned means the pair was validated and the record persisted, but no
	// choreography step has completed.
	SwapPlanned SwapState = "planned"
	// SwapStaging means page A has moved from NodeA into the single temp frame.
	SwapStaging SwapState = "staging"
	// SwapCrossed means page B has moved from NodeB into NodeA (the frame freed
	// by A's departure).
	SwapCrossed SwapState = "crossed"
	// SwapLanded means page A has moved from the temp frame into NodeB: every
	// physical move is durable but the ledger commit has not happened yet.
	SwapLanded SwapState = "landed"
	// SwapCommitted is the single confirmation point: both ledger pages now
	// reside on the exchanged nodes and billing still belongs to the original
	// owners (ownership never changes).
	SwapCommitted SwapState = "committed"
	// SwapAborted is terminal after an explicit compensating rollback.
	SwapAborted SwapState = "aborted"
)

// SwapTempStagingNode is the sentinel node id for the controller-managed single
// temporary page frame. It is used when neither endpoint node (both full) nor
// any other topology node can offer one page of spare capacity. The temp frame
// is only ever occupied transiently and is never charged to a process.
const SwapTempStagingNode = -1

// SwapStep names one idempotent backend move of the exchange choreography.
type SwapStep struct {
	Name        string `json:"name"`
	OperationID string `json:"operation_id"`
	Page        PageID `json:"page"`
	From        int    `json:"from"`
	To          int    `json:"to"`
	Bytes       uint64 `json:"bytes"`
	Done        bool   `json:"done"`
	Sequence    uint64 `json:"sequence,omitempty"`
	Attempt     uint32 `json:"attempt"`
	Error       string `json:"error,omitempty"`
}

// PageSwap is the durable record of one requested exchange of two same-shape
// pages owned by two processes. NodeA/NodeB are the original (pre-swap) ledger
// residencies captured at plan time; CommitSwap flips PageA to NodeB and
// PageB to NodeA in one atomic ledger update.
type PageSwap struct {
	ID            string            `json:"id"`
	TopologyEpoch uint64            `json:"topology_epoch"`
	State         SwapState         `json:"state"`
	ProcessA      string            `json:"process_a"`
	ProcessB      string            `json:"process_b"`
	PageA         PageID            `json:"page_a"`
	PageB         PageID            `json:"page_b"`
	NodeA         int               `json:"node_a"`
	NodeB         int               `json:"node_b"`
	TempNode      int               `json:"temp_node"`
	Kind          topology.PageKind `json:"kind"`
	Bytes         uint64            `json:"bytes"`
	// Noop is true when both pages already share a node; the exchange has
	// nothing to move and is committed immediately.
	Noop bool `json:"noop,omitempty"`
	// PolicyGenerationA/B capture the owning processes' policy generations at
	// plan time so a mid-flight allowed-node change blocks resume.
	PolicyGenerationA uint64     `json:"policy_generation_a"`
	PolicyGenerationB uint64     `json:"policy_generation_b"`
	Steps             []SwapStep `json:"steps"`
	Attempts          int        `json:"attempts"`
	LastError         string     `json:"last_error,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	CommittedAt       time.Time  `json:"committed_at,omitempty"`
}

// Clone returns a deep copy so callers cannot mutate stored state without a
// store method.
func (s PageSwap) Clone() PageSwap {
	c := s
	c.Steps = append([]SwapStep(nil), s.Steps...)
	return c
}

// Committed reports whether the exchange is confirmed in the ledger.
func (s PageSwap) Committed() bool { return s.State == SwapCommitted }

func (s *Store) PutSwap(sw PageSwap) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sw.ID == "" {
		return errors.New("swap id is required")
	}
	if _, ok := s.Swaps[sw.ID]; ok {
		return fmt.Errorf("swap %q already exists", sw.ID)
	}
	now := s.Now().UTC()
	sw.CreatedAt = now
	sw.UpdatedAt = now
	if sw.State == "" {
		sw.State = SwapPlanned
	}
	sw.Steps = append([]SwapStep(nil), sw.Steps...)
	s.Swaps[sw.ID] = sw
	s.Generation++
	return nil
}

func (s *Store) Swap(id string) (PageSwap, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sw, ok := s.Swaps[id]
	if !ok {
		return PageSwap{}, false
	}
	return sw.Clone(), true
}

// AllSwaps returns every persisted swap record sorted by id.
func (s *Store) AllSwaps() []PageSwap {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]PageSwap, 0, len(s.Swaps))
	for _, sw := range s.Swaps {
		out = append(out, sw.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Store) UpdateSwap(sw PageSwap) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.Swaps[sw.ID]; !ok {
		return fmt.Errorf("unknown swap %q", sw.ID)
	}
	sw.UpdatedAt = s.Now().UTC()
	sw.Steps = append([]SwapStep(nil), sw.Steps...)
	s.Swaps[sw.ID] = sw
	s.Generation++
	return nil
}

// RecordSwapStep marks one choreography step as durably executed and advances
// the swap phase from the number of completed steps.
func (s *Store) RecordSwapStep(id string, index int, sequence uint64) (PageSwap, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sw, ok := s.Swaps[id]
	if !ok {
		return PageSwap{}, fmt.Errorf("unknown swap %q", id)
	}
	if index < 0 || index >= len(sw.Steps) {
		return PageSwap{}, errors.New("swap step index out of range")
	}
	st := sw.Steps[index]
	st.Done = true
	st.Sequence = sequence
	st.Error = ""
	sw.Steps[index] = st
	sw.LastError = ""
	done := 0
	for _, x := range sw.Steps {
		if x.Done {
			done++
		}
	}
	switch {
	case done >= len(sw.Steps):
		sw.State = SwapLanded
	case done >= 2:
		sw.State = SwapCrossed
	case done >= 1:
		sw.State = SwapStaging
	}
	sw.UpdatedAt = s.Now().UTC()
	s.Swaps[id] = sw
	s.Generation++
	return sw.Clone(), nil
}

// MarkSwapStepError records a failed step attempt without changing phase. The
// step stays pending so a retry with the same stable OperationID resumes it.
func (s *Store) MarkSwapStepError(id string, index int, msg string) (PageSwap, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sw, ok := s.Swaps[id]
	if !ok {
		return PageSwap{}, fmt.Errorf("unknown swap %q", id)
	}
	if index < 0 || index >= len(sw.Steps) {
		return PageSwap{}, errors.New("swap step index out of range")
	}
	st := sw.Steps[index]
	st.Attempt++
	st.Error = msg
	sw.Steps[index] = st
	sw.Attempts++
	sw.LastError = msg
	sw.UpdatedAt = s.Now().UTC()
	s.Swaps[id] = sw
	s.Generation++
	return sw.Clone(), nil
}

// CommitSwap is the swap's confirmation point. It verifies that every
// physical step completed and that both ledger pages still sit at their
// original recorded nodes (the pre-commit accounting), then flips both
// residencies in a single locked update. Until this method succeeds the
// ledger and billing continue to describe the original pair.
func (s *Store) CommitSwap(id string) (PageSwap, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sw, ok := s.Swaps[id]
	if !ok {
		return PageSwap{}, fmt.Errorf("unknown swap %q", id)
	}
	if sw.State == SwapCommitted {
		return sw.Clone(), nil
	}
	if sw.State == SwapAborted {
		return PageSwap{}, fmt.Errorf("swap %q was aborted", id)
	}
	if sw.Noop {
		now := s.Now().UTC()
		sw.State = SwapCommitted
		sw.CommittedAt = now
		sw.UpdatedAt = now
		sw.LastError = ""
		s.Swaps[id] = sw
		s.Generation++
		return sw.Clone(), nil
	}
	for i, st := range sw.Steps {
		if !st.Done {
			return PageSwap{}, fmt.Errorf("swap %q step %d (%s) is not complete", id, i, st.Name)
		}
	}
	pa, ok := s.Pages[sw.PageA.String()]
	if !ok || pa.ID.Generation != sw.PageA.Generation || pa.Node != sw.NodeA {
		return PageSwap{}, fmt.Errorf("swap page A %s no longer matches its original residency on node %d", sw.PageA, sw.NodeA)
	}
	pb, ok := s.Pages[sw.PageB.String()]
	if !ok || pb.ID.Generation != sw.PageB.Generation || pb.Node != sw.NodeB {
		return PageSwap{}, fmt.Errorf("swap page B %s no longer matches its original residency on node %d", sw.PageB, sw.NodeB)
	}
	now := s.Now().UTC()
	pa.Node = sw.NodeB
	pa.LastBatch = id
	pa.UpdatedAt = now
	pb.Node = sw.NodeA
	pb.LastBatch = id
	pb.UpdatedAt = now
	s.Pages[pa.ID.String()] = pa
	s.Pages[pb.ID.String()] = pb
	sw.State = SwapCommitted
	sw.CommittedAt = now
	sw.UpdatedAt = now
	sw.LastError = ""
	s.Swaps[id] = sw
	// Recompute degraded/active state for both owners; the committed
	// destinations were policy-validated, so no new stranded bytes appear.
	s.recomputeStrandedLocked(sw.ProcessA)
	if sw.ProcessB != sw.ProcessA {
		s.recomputeStrandedLocked(sw.ProcessB)
	}
	s.Generation++
	return sw.Clone(), nil
}

// AbortSwap terminates a swap after its physical moves have been compensated
// back to the original arrangement. Ledger page nodes are untouched by the
// swap protocol until CommitSwap, so no page flip is needed here.
func (s *Store) AbortSwap(id, reason string) (PageSwap, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sw, ok := s.Swaps[id]
	if !ok {
		return PageSwap{}, fmt.Errorf("unknown swap %q", id)
	}
	if sw.State == SwapCommitted {
		return PageSwap{}, fmt.Errorf("committed swap %q cannot be aborted", id)
	}
	sw.State = SwapAborted
	sw.LastError = reason
	sw.UpdatedAt = s.Now().UTC()
	s.Swaps[id] = sw
	s.Generation++
	return sw.Clone(), nil
}
