package residency

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"numaweft/ledger"
	"numaweft/topology"
)

var ErrInjected = errors.New("injected residency failure")

type Observation struct {
	Page       ledger.PageID     `json:"page"`
	Node       int               `json:"node"`
	Kind       topology.PageKind `json:"kind"`
	Bytes      uint64            `json:"bytes"`
	Generation uint64            `json:"generation"`
	Sequence   uint64            `json:"sequence"`
}
type MoveRequest struct {
	OperationID string        `json:"operation_id"`
	Page        ledger.PageID `json:"page"`
	From        int           `json:"from"`
	To          int           `json:"to"`
	Bytes       uint64        `json:"bytes"`
}
type MoveReceipt struct {
	OperationID string        `json:"operation_id"`
	Page        ledger.PageID `json:"page"`
	From        int           `json:"from"`
	To          int           `json:"to"`
	Bytes       uint64        `json:"bytes"`
	Sequence    uint64        `json:"sequence"`
	Replayed    bool          `json:"replayed"`
}

type Backend interface {
	Materialize([]Observation) error
	Move(MoveRequest) (MoveReceipt, error)
	Observe(processID string) []Observation
	InjectMoveFailure(ordinal int, errorText string)
	RelocateExternally(ledger.PageID, int) error
	Release(id ledger.PageID) error
	Rematerialize(Observation) error
	Snapshot() Snapshot
	Restore(Snapshot) error
}
type Snapshot struct {
	Sequence  uint64         `json:"sequence"`
	Pages     []Observation  `json:"pages"`
	Receipts  []MoveReceipt  `json:"receipts"`
	MoveCount int            `json:"move_count"`
	Failures  map[int]string `json:"failures,omitempty"`
}

type Synthetic struct {
	mu        sync.RWMutex
	sequence  uint64
	pages     map[string]Observation
	receipts  map[string]MoveReceipt
	moveCount int
	failures  map[int]string
}

func NewSynthetic() *Synthetic {
	return &Synthetic{pages: map[string]Observation{}, receipts: map[string]MoveReceipt{}, failures: map[int]string{}}
}

func (b *Synthetic) Materialize(pages []Observation) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, p := range pages {
		key := p.Page.String()
		if old, ok := b.pages[key]; ok {
			if old.Node != p.Node || old.Bytes != p.Bytes || old.Kind != p.Kind {
				return fmt.Errorf("page %s already materialized differently", key)
			}
			continue
		}
		if p.Bytes == 0 || !p.Kind.Valid() {
			return fmt.Errorf("invalid page %s", key)
		}
		b.sequence++
		p.Sequence = b.sequence
		b.pages[key] = p
	}
	return nil
}

func (b *Synthetic) Move(r MoveRequest) (MoveReceipt, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if prior, ok := b.receipts[r.OperationID]; ok {
		prior.Replayed = true
		return prior, nil
	}
	b.moveCount++
	if msg, ok := b.failures[b.moveCount]; ok {
		if msg == "" {
			msg = ErrInjected.Error()
		}
		return MoveReceipt{}, fmt.Errorf("%w at move %d: %s", ErrInjected, b.moveCount, msg)
	}
	key := r.Page.String()
	p, ok := b.pages[key]
	if !ok {
		return MoveReceipt{}, fmt.Errorf("backend page %s not found", key)
	}
	if p.Page.Generation != r.Page.Generation {
		return MoveReceipt{}, fmt.Errorf("backend generation conflict for %s", key)
	}
	if p.Node != r.From {
		return MoveReceipt{}, fmt.Errorf("backend page %s resides on %d, expected %d", key, p.Node, r.From)
	}
	if p.Bytes != r.Bytes {
		return MoveReceipt{}, fmt.Errorf("backend page %s has %d bytes, expected %d", key, p.Bytes, r.Bytes)
	}
	b.sequence++
	p.Node = r.To
	p.Sequence = b.sequence
	b.pages[key] = p
	receipt := MoveReceipt{OperationID: r.OperationID, Page: r.Page, From: r.From, To: r.To, Bytes: r.Bytes, Sequence: b.sequence}
	b.receipts[r.OperationID] = receipt
	return receipt, nil
}

func (b *Synthetic) Observe(processID string) []Observation {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := []Observation{}
	for _, p := range b.pages {
		if processID == "" || p.Page.ProcessID == processID {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Page.String() < out[j].Page.String() })
	return out
}
func (b *Synthetic) InjectMoveFailure(ordinal int, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures[ordinal] = msg
}
func (b *Synthetic) RelocateExternally(id ledger.PageID, node int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.pages[id.String()]
	if !ok {
		return errors.New("page not found")
	}
	b.sequence++
	p.Node = node
	p.Sequence = b.sequence
	b.pages[id.String()] = p
	return nil
}

// Release removes a page from the backend after checking its full identity.
// A stale generation or unknown slot is rejected so an old batch can never
// evict a newer generation occupying the same mapping index.
func (b *Synthetic) Release(id ledger.PageID) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := id.String()
	p, ok := b.pages[key]
	if !ok {
		// Search for a recycled slot whose generation moved on, to give the
		// caller a precise conflict rather than a generic not-found.
		for _, other := range b.pages {
			slot := other.Page.Slot()
			if slot == id.Slot() && other.Page.Generation != id.Generation {
				return fmt.Errorf("backend generation conflict for %s: slot is now at generation %d", slot.String(), other.Page.Generation)
			}
		}
		return fmt.Errorf("backend page %s not found", key)
	}
	if p.Page.Generation != id.Generation {
		return fmt.Errorf("backend generation conflict for %s", key)
	}
	b.sequence++
	delete(b.pages, key)
	return nil
}

// Rematerialize restores a previously released observation. It is used to
// roll back a release when the ledger cannot commit atomically. An existing
// entry with the same full identity is left untouched.
func (b *Synthetic) Rematerialize(o Observation) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := o.Page.String()
	if old, ok := b.pages[key]; ok {
		if old.Node != o.Node || old.Bytes != o.Bytes || old.Kind != o.Kind {
			return fmt.Errorf("page %s already materialized differently", key)
		}
		return nil
	}
	if o.Bytes == 0 || !o.Kind.Valid() {
		return fmt.Errorf("invalid page %s", key)
	}
	b.sequence++
	o.Sequence = b.sequence
	b.pages[key] = o
	return nil
}
func (b *Synthetic) Snapshot() Snapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	s := Snapshot{Sequence: b.sequence, MoveCount: b.moveCount, Failures: map[int]string{}}
	for _, p := range b.pages {
		s.Pages = append(s.Pages, p)
	}
	for _, r := range b.receipts {
		s.Receipts = append(s.Receipts, r)
	}
	for k, v := range b.failures {
		s.Failures[k] = v
	}
	sort.Slice(s.Pages, func(i, j int) bool { return s.Pages[i].Page.String() < s.Pages[j].Page.String() })
	sort.Slice(s.Receipts, func(i, j int) bool { return s.Receipts[i].OperationID < s.Receipts[j].OperationID })
	return s
}
func (b *Synthetic) Restore(s Snapshot) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	pages := map[string]Observation{}
	for _, p := range s.Pages {
		if _, ok := pages[p.Page.String()]; ok {
			return fmt.Errorf("duplicate backend page %s", p.Page.String())
		}
		pages[p.Page.String()] = p
	}
	receipts := map[string]MoveReceipt{}
	for _, r := range s.Receipts {
		receipts[r.OperationID] = r
	}
	b.sequence = s.Sequence
	b.moveCount = s.MoveCount
	b.pages = pages
	b.receipts = receipts
	b.failures = map[int]string{}
	for k, v := range s.Failures {
		b.failures[k] = v
	}
	return nil
}
