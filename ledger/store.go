package ledger

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"numaweft/topology"
)

var ErrConflict = errors.New("ledger generation conflict")

type Store struct {
	mu         sync.RWMutex
	Generation uint64                    `json:"generation"`
	Processes  map[string]Process        `json:"processes"`
	Mappings   map[string]Mapping        `json:"mappings"`
	Pages      map[string]Page           `json:"pages"`
	Quotes     map[string]Quote          `json:"quotes"`
	Batches    map[string]MigrationBatch `json:"batches"`
	Receipts   map[string][]byte         `json:"receipts"`
	Now        func() time.Time          `json:"-"`
}

func New() *Store {
	return &Store{Generation: 1, Processes: map[string]Process{}, Mappings: map[string]Mapping{}, Pages: map[string]Page{}, Quotes: map[string]Quote{}, Batches: map[string]MigrationBatch{}, Receipts: map[string][]byte{}, Now: time.Now}
}

func (s *Store) Clone() *Store { s.mu.RLock(); defer s.mu.RUnlock(); return s.cloneLocked() }
func (s *Store) cloneLocked() *Store {
	o := New()
	o.Generation = s.Generation
	o.Now = s.Now
	for k, v := range s.Processes {
		v.CPUs = append([]int(nil), v.CPUs...)
		v.AllowedNodes = append([]int(nil), v.AllowedNodes...)
		v.PreferredTiers = append([]string(nil), v.PreferredTiers...)
		o.Processes[k] = v
	}
	for k, v := range s.Mappings {
		o.Mappings[k] = v
	}
	for k, v := range s.Pages {
		o.Pages[k] = v
	}
	for k, v := range s.Quotes {
		o.Quotes[k] = v
	}
	for k, v := range s.Batches {
		v.Moves = append([]Move(nil), v.Moves...)
		o.Batches[k] = v
	}
	for k, v := range s.Receipts {
		o.Receipts[k] = append([]byte(nil), v...)
	}
	return o
}

func (s *Store) RegisterProcess(p Process) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.ID == "" {
		return errors.New("process id is required")
	}
	if _, ok := s.Processes[p.ID]; ok {
		return fmt.Errorf("process %q already exists", p.ID)
	}
	if len(p.AllowedNodes) == 0 {
		return errors.New("allowed nodes are required")
	}
	p.AllowedNodes = uniqueSorted(p.AllowedNodes)
	p.CPUs = uniqueSorted(p.CPUs)
	if p.State == "" {
		p.State = ProcessActive
	}
	p.PolicyGeneration = 1
	p.CreatedAt = s.Now().UTC()
	s.Processes[p.ID] = p
	s.Generation++
	return nil
}

func (s *Store) Process(id string) (Process, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.Processes[id]
	p.AllowedNodes = append([]int(nil), p.AllowedNodes...)
	p.CPUs = append([]int(nil), p.CPUs...)
	p.PreferredTiers = append([]string(nil), p.PreferredTiers...)
	return p, ok
}
func (s *Store) SetAllowedNodes(id string, nodes []int) (Process, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.Processes[id]
	if !ok {
		return p, fmt.Errorf("unknown process %q", id)
	}
	if len(nodes) == 0 {
		return p, errors.New("allowed nodes cannot be empty")
	}
	p.AllowedNodes = uniqueSorted(nodes)
	p.PolicyGeneration++
	p.StrandedBytes = 0
	for _, page := range s.Pages {
		if page.ID.ProcessID == id && !ContainsInt(p.AllowedNodes, page.Node) && page.Pinned {
			p.StrandedBytes += page.Bytes
		}
	}
	if p.StrandedBytes > 0 {
		p.State = ProcessDegraded
	} else {
		p.State = ProcessActive
	}
	s.Processes[id] = p
	s.Generation++
	return p, nil
}

func (s *Store) SetPinned(id PageID, pinned bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := id.String()
	p, ok := s.Pages[key]
	if !ok {
		return fmt.Errorf("unknown page %s", key)
	}
	p.Pinned = pinned
	p.UpdatedAt = s.Now().UTC()
	s.Pages[key] = p
	s.recomputeStrandedLocked(p.ID.ProcessID)
	s.Generation++
	return nil
}
func (s *Store) SetHotness(id PageID, hot uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := id.String()
	p, ok := s.Pages[key]
	if !ok {
		return fmt.Errorf("unknown page %s", key)
	}
	p.Hotness = hot
	p.UpdatedAt = s.Now().UTC()
	s.Pages[key] = p
	s.Generation++
	return nil
}

func (s *Store) CreateMapping(m Mapping) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.ID == "" || m.ProcessID == "" {
		return errors.New("mapping and process id are required")
	}
	if _, ok := s.Processes[m.ProcessID]; !ok {
		return fmt.Errorf("unknown process %q", m.ProcessID)
	}
	if _, ok := s.Mappings[m.ID]; ok {
		return fmt.Errorf("mapping %q already exists", m.ID)
	}
	if !m.Kind.Valid() || m.PageSize == 0 || m.Length == 0 || m.Length%m.PageSize != 0 {
		return errors.New("invalid mapping size or page kind")
	}
	m.CreatedAt = s.Now().UTC()
	s.Mappings[m.ID] = m
	s.Generation++
	return nil
}

// CreateQuote offers capacity for one node/page-kind and immediately holds it.
// A quote id is a permanent identity: reusing an id of an expired, released or
// fulfilled quote is rejected rather than silently recreating the offer.
func (s *Store) CreateQuote(q Quote, cap uint64) (Quote, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweepExpiredLocked()
	now := s.Now().UTC()
	if q.ID == "" {
		return q, errors.New("quote id is required")
	}
	if old, ok := s.Quotes[q.ID]; ok {
		return q, fmt.Errorf("quote %q already exists in state %s; quote ids cannot be reused", q.ID, old.EffectiveState(now))
	}
	if _, ok := s.Processes[q.ProcessID]; !ok {
		return q, fmt.Errorf("unknown process %q", q.ProcessID)
	}
	if !q.Kind.Valid() {
		return q, errors.New("invalid page kind")
	}
	if q.Bytes == 0 {
		return q, errors.New("quote bytes must be positive")
	}
	u := s.usageLocked(q.Node, q.Kind)
	if u.Used+u.Reserved+q.Bytes > cap {
		return q, fmt.Errorf("capacity exceeded on node %d for %s: used=%d reserved=%d request=%d capacity=%d", q.Node, q.Kind, u.Used, u.Reserved, q.Bytes, cap)
	}
	if q.ExpiresAt.IsZero() {
		q.ExpiresAt = now.Add(time.Minute)
	}
	q.ExpiresAt = q.ExpiresAt.UTC()
	if !q.ExpiresAt.After(now) {
		return q, fmt.Errorf("quote %q deadline %s is already in the past", q.ID, q.ExpiresAt)
	}
	q.State = QuoteOffered
	q.CreatedAt = now
	q.UpdatedAt = now
	s.Quotes[q.ID] = q
	s.Generation++
	return q, nil
}

// Quote returns a quote by id. The second result is false when no such id was
// ever recorded; terminal (expired/released/fulfilled) quotes remain readable.
func (s *Store) Quote(id string) (Quote, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.Quotes[id]
	return q, ok
}

// AllQuotes returns every quote ever created, including terminal ones, sorted
// by id for deterministic inspection and audit output.
func (s *Store) AllQuotes() []Quote {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Quote, 0, len(s.Quotes))
	for _, q := range s.Quotes {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// FulfillQuote commits pages against an offered quote exactly once. Capacity
// held by the quote converts into real page charges; the quote is retained in
// state fulfilled so a second fulfillment attempt fails instead of double
// charging. An expired quote is rejected even though its capacity was freed.
func (s *Store) FulfillQuote(quoteID string, pages []Page) ([]Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweepExpiredLocked()
	now := s.Now().UTC()
	q, ok := s.Quotes[quoteID]
	if !ok {
		return nil, fmt.Errorf("unknown quote %q", quoteID)
	}
	switch q.State {
	case QuoteFulfilled:
		return nil, fmt.Errorf("quote %q was already fulfilled at %s and cannot be fulfilled twice", quoteID, q.FulfilledAt)
	case QuoteExpired:
		return nil, fmt.Errorf("quote %q expired at %s; its capacity was released but the quote cannot be fulfilled", quoteID, q.ExpiresAt)
	case QuoteReleased:
		return nil, fmt.Errorf("quote %q was released at %s and cannot be fulfilled", quoteID, q.ReleasedAt)
	}
	if q.State != QuoteOffered || !q.ExpiresAt.After(now) {
		return nil, fmt.Errorf("quote %q is no longer open", quoteID)
	}
	var total uint64
	for _, p := range pages {
		if p.ID.ProcessID != q.ProcessID || p.Node != q.Node || p.Kind != q.Kind {
			return nil, errors.New("page does not match quote")
		}
		total += p.Bytes
		if _, exists := s.Pages[p.ID.String()]; exists {
			return nil, fmt.Errorf("page %s already exists", p.ID.String())
		}
	}
	if total != q.Bytes {
		return nil, fmt.Errorf("page bytes %d differ from quote %d", total, q.Bytes)
	}
	for i := range pages {
		pages[i].Charge = pages[i].Bytes
		pages[i].UpdatedAt = now
		s.Pages[pages[i].ID.String()] = pages[i]
	}
	q.State = QuoteFulfilled
	q.FulfilledAt = now
	q.UpdatedAt = now
	if len(pages) > 0 {
		q.MappingID = pages[0].ID.MappingID
	}
	q.FulfillBytes = total
	s.Quotes[quoteID] = q
	s.Generation++
	return append([]Page(nil), pages...), nil
}

// ReleaseQuote explicitly cancels an offered quote and frees its capacity.
// Terminal quotes are returned unchanged so release is safe to retry.
func (s *Store) ReleaseQuote(id string) (Quote, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweepExpiredLocked()
	q, ok := s.Quotes[id]
	if !ok {
		return q, fmt.Errorf("unknown quote %q", id)
	}
	if q.State == QuoteOffered {
		q.State = QuoteReleased
		q.ReleasedAt = s.Now().UTC()
		q.UpdatedAt = q.ReleasedAt
		s.Quotes[id] = q
		s.Generation++
	}
	return q, nil
}

func (s *Store) Page(id PageID) (Page, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.Pages[id.String()]
	return p, ok
}
func (s *Store) PagesForProcess(processID string) []Page {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Page{}
	for _, p := range s.Pages {
		if p.ID.ProcessID == processID {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}
func (s *Store) AllPages() []Page {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Page, 0, len(s.Pages))
	for _, p := range s.Pages {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}

// Usage reports committed bytes and bytes held by currently offered quotes
// for one node/page-kind. Expired, released and fulfilled quotes never hold
// capacity, so their bytes do not appear in Reserved.
func (s *Store) Usage(node int, kind topology.PageKind) Usage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.usageLocked(node, kind)
}
func (s *Store) usageLocked(node int, kind topology.PageKind) Usage {
	u := Usage{}
	for _, p := range s.Pages {
		if p.Node == node && p.Kind == kind {
			u.Used += p.Bytes
		}
	}
	now := s.Now()
	for _, q := range s.Quotes {
		if q.Node == node && q.Kind == kind && q.HoldsCapacity(now) {
			u.Reserved += q.Bytes
		}
	}
	return u
}

// sweepExpiredLocked transitions offered quotes whose deadline has passed into
// the terminal expired state. Records are retained so old quotes stay auditable
// and their ids can never be re-created or fulfilled; only their held capacity
// is released (excluded from usageLocked once the state changes).
func (s *Store) sweepExpiredLocked() {
	now := s.Now()
	changed := false
	for id, q := range s.Quotes {
		if q.State == QuoteOffered && !q.ExpiresAt.After(now) {
			q.State = QuoteExpired
			q.UpdatedAt = now.UTC()
			s.Quotes[id] = q
			changed = true
		}
	}
	if changed {
		s.Generation++
	}
}

// AdvanceClock moves the ledger clock by d, after which any deadline that has
// passed is swept into the expired state. Used for deterministic validation
// and for honoring original deadlines after a reopen.
func (s *Store) AdvanceClock(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d <= 0 {
		s.sweepExpiredLocked()
		return
	}
	base := s.Now()
	s.Now = func() time.Time { return base.Add(d) }
	s.sweepExpiredLocked()
}

// SetClock pins the ledger clock to t.
func (s *Store) SetClock(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Now = func() time.Time { return t }
	s.sweepExpiredLocked()
}

func (s *Store) PutBatch(b MigrationBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b.ID == "" {
		return errors.New("batch id required")
	}
	if _, ok := s.Batches[b.ID]; ok {
		return fmt.Errorf("batch %q already exists", b.ID)
	}
	b.CreatedAt = s.Now().UTC()
	b.UpdatedAt = b.CreatedAt
	if b.State == "" {
		b.State = BatchPlanned
	}
	s.Batches[b.ID] = b
	s.Generation++
	return nil
}
func (s *Store) Batch(id string) (MigrationBatch, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.Batches[id]
	b.Moves = append([]Move(nil), b.Moves...)
	return b, ok
}
func (s *Store) UpdateBatch(b MigrationBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.Batches[b.ID]; !ok {
		return fmt.Errorf("unknown batch %q", b.ID)
	}
	b.UpdatedAt = s.Now().UTC()
	b.Moves = append([]Move(nil), b.Moves...)
	s.Batches[b.ID] = b
	s.Generation++
	return nil
}

func (s *Store) CommitMove(batchID string, index int, expected PageID, to int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.Batches[batchID]
	if !ok {
		return fmt.Errorf("unknown batch %q", batchID)
	}
	if index < 0 || index >= len(b.Moves) {
		return fmt.Errorf("move index %d out of range", index)
	}
	m := b.Moves[index]
	if m.Page != expected {
		return ErrConflict
	}
	page, ok := s.Pages[expected.String()]
	if !ok || page.ID.Generation != expected.Generation || page.Node != m.From {
		return ErrConflict
	}
	if m.Status == "done" {
		return nil
	}
	page.Node = to
	page.LastBatch = batchID
	page.UpdatedAt = s.Now().UTC()
	s.Pages[expected.String()] = page
	m.Status = "done"
	m.Error = ""
	b.Moves[index] = m
	b.MovedBytes += m.Bytes
	if index == b.Cursor {
		for b.Cursor < len(b.Moves) && b.Moves[b.Cursor].Status == "done" {
			b.Cursor++
		}
	}
	if b.Cursor == len(b.Moves) {
		b.State = BatchCompleted
	} else {
		b.State = BatchRunning
	}
	b.UpdatedAt = s.Now().UTC()
	s.Batches[batchID] = b
	s.recomputeStrandedLocked(page.ID.ProcessID)
	s.Generation++
	return nil
}

func (s *Store) MarkMoveError(batchID string, index int, msg string, blocked bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.Batches[batchID]
	if !ok {
		return fmt.Errorf("unknown batch %q", batchID)
	}
	if index < 0 || index >= len(b.Moves) {
		return errors.New("move index out of range")
	}
	m := b.Moves[index]
	m.Attempt++
	m.Error = msg
	if blocked {
		m.Status = "blocked"
		b.State = BatchBlocked
		b.BlockedBytes += m.Bytes
	} else {
		m.Status = "retry"
		b.State = BatchRunning
	}
	b.Moves[index] = m
	b.UpdatedAt = s.Now().UTC()
	s.Batches[batchID] = b
	s.Generation++
	return nil
}

func (s *Store) recomputeStrandedLocked(processID string) {
	p, ok := s.Processes[processID]
	if !ok {
		return
	}
	p.StrandedBytes = 0
	for _, page := range s.Pages {
		if page.ID.ProcessID == processID && !ContainsInt(p.AllowedNodes, page.Node) && page.Pinned {
			p.StrandedBytes += page.Bytes
		}
	}
	if p.StrandedBytes > 0 {
		p.State = ProcessDegraded
	} else if p.State != ProcessStopped {
		p.State = ProcessActive
	}
	s.Processes[processID] = p
}
func uniqueSorted(in []int) []int {
	m := map[int]bool{}
	for _, v := range in {
		m[v] = true
	}
	out := make([]int, 0, len(m))
	for v := range m {
		out = append(out, v)
	}
	sort.Ints(out)
	return out
}

func (s *Store) PutReceipt(key string, b []byte) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.Receipts[key]; ok {
		return append([]byte(nil), old...), true
	}
	s.Receipts[key] = append([]byte(nil), b...)
	s.Generation++
	return b, false
}
func (s *Store) Receipt(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.Receipts[key]
	return append([]byte(nil), b...), ok
}
