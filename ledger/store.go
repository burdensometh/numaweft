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
	mu                 sync.RWMutex
	Generation         uint64                       `json:"generation"`
	Processes          map[string]Process           `json:"processes"`
	Mappings           map[string]Mapping           `json:"mappings"`
	Pages              map[string]Page              `json:"pages"`
	Reservations       map[string]Reservation       `json:"reservations"`
	Batches            map[string]MigrationBatch    `json:"batches"`
	RebindTransactions map[string]RebindTransaction `json:"-"`
	Receipts           map[string][]byte            `json:"receipts"`
	Now                func() time.Time             `json:"-"`
}

func New() *Store {
	return &Store{Generation: 1, Processes: map[string]Process{}, Mappings: map[string]Mapping{}, Pages: map[string]Page{}, Reservations: map[string]Reservation{}, Batches: map[string]MigrationBatch{}, RebindTransactions: map[string]RebindTransaction{}, Receipts: map[string][]byte{}, Now: time.Now}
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
	for k, v := range s.Reservations {
		o.Reservations[k] = v
	}
	for k, v := range s.Batches {
		v.Moves = append([]Move(nil), v.Moves...)
		o.Batches[k] = v
	}
	for k, v := range s.RebindTransactions {
		v.TargetNodes = append([]int(nil), v.TargetNodes...)
		v.Moves = append([]RebindMove(nil), v.Moves...)
		v.Exceptions = append([]RebindException(nil), v.Exceptions...)
		o.RebindTransactions[k] = v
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
	if txn, ok := s.openRebindLocked(id); ok {
		return p, fmt.Errorf("process %q has open rebind transaction %q; commit or cancel it first", id, txn.ID)
	}
	return s.setAllowedNodesLocked(p, nodes)
}

func (s *Store) setAllowedNodesLocked(p Process, nodes []int) (Process, error) {
	p.AllowedNodes = uniqueSorted(nodes)
	p.PolicyGeneration++
	p.StrandedBytes = 0
	for _, page := range s.Pages {
		if page.ID.ProcessID == p.ID && !ContainsInt(p.AllowedNodes, page.Node) && page.Pinned {
			p.StrandedBytes += page.Bytes
		}
	}
	if p.StrandedBytes > 0 {
		p.State = ProcessDegraded
	} else {
		p.State = ProcessActive
	}
	s.Processes[p.ID] = p
	s.Generation++
	return p, nil
}

// PublishRebindPolicy publishes the target node set of a committed rebind
// transaction in one generation check-and-set. It is the only path that may
// change the policy while a rebind transaction exists.
func (s *Store) PublishRebindPolicy(txnID string) (Process, RebindTransaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	txn, ok := s.RebindTransactions[txnID]
	if !ok {
		return Process{}, txn, fmt.Errorf("unknown rebind transaction %q", txnID)
	}
	p, ok := s.Processes[txn.ProcessID]
	if !ok {
		return p, txn, fmt.Errorf("process %q no longer exists", txn.ProcessID)
	}
	if p.PolicyGeneration != txn.PolicyGeneration {
		return p, txn, fmt.Errorf("%w: process policy changed from generation %d to %d; rebind %q must be replayed", ErrConflict, txn.PolicyGeneration, p.PolicyGeneration, txnID)
	}
	if sameInts(p.AllowedNodes, txn.TargetNodes) {
		// No actual policy change; do not burn a generation.
		return p, txn, nil
	}
	updated, err := s.setAllowedNodesLocked(p, txn.TargetNodes)
	if err != nil {
		return p, txn, err
	}
	txn.PublishedGeneration = updated.PolicyGeneration
	txn.UpdatedAt = s.Now().UTC()
	s.RebindTransactions[txnID] = txn
	return updated, txn, nil
}

func (s *Store) openRebindLocked(processID string) (RebindTransaction, bool) {
	for _, txn := range s.RebindTransactions {
		if txn.ProcessID == processID && txn.State == RebindOpen {
			return txn, true
		}
	}
	return RebindTransaction{}, false
}

// OpenRebindTransaction returns the currently open transaction for a process, if any.
func (s *Store) OpenRebindTransaction(processID string) (RebindTransaction, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.openRebindLocked(processID)
}

// PutRebindTransaction stores a freshly planned rebind transaction, refusing
// duplicate ids and a second open transaction for the same process.
func (s *Store) PutRebindTransaction(txn RebindTransaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if txn.ID == "" {
		return errors.New("rebind transaction id required")
	}
	if _, ok := s.RebindTransactions[txn.ID]; ok {
		return fmt.Errorf("rebind transaction %q already exists", txn.ID)
	}
	if other, ok := s.openRebindLocked(txn.ProcessID); ok {
		return fmt.Errorf("process %q already has open rebind transaction %q", txn.ProcessID, other.ID)
	}
	now := s.Now().UTC()
	txn.CreatedAt = now
	txn.UpdatedAt = now
	if txn.State == "" {
		txn.State = RebindOpen
	}
	s.RebindTransactions[txn.ID] = txn
	s.Generation++
	return nil
}

func (s *Store) Rebind(id string) (RebindTransaction, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	txn, ok := s.RebindTransactions[id]
	txn.TargetNodes = append([]int(nil), txn.TargetNodes...)
	txn.Moves = append([]RebindMove(nil), txn.Moves...)
	txn.Exceptions = append([]RebindException(nil), txn.Exceptions...)
	return txn, ok
}

func (s *Store) UpdateRebind(txn RebindTransaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.RebindTransactions[txn.ID]; !ok {
		return fmt.Errorf("unknown rebind transaction %q", txn.ID)
	}
	txn.UpdatedAt = s.Now().UTC()
	txn.TargetNodes = append([]int(nil), txn.TargetNodes...)
	txn.Moves = append([]RebindMove(nil), txn.Moves...)
	txn.Exceptions = append([]RebindException(nil), txn.Exceptions...)
	s.RebindTransactions[txn.ID] = txn
	s.Generation++
	return nil
}

// CommitRebindMove applies one move of an open rebind transaction. Done moves
// are idempotent: a repeated call reports success without touching the page
// or byte counters again.
func (s *Store) CommitRebindMove(txnID string, index int, expected PageID, to int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	txn, ok := s.RebindTransactions[txnID]
	if !ok {
		return fmt.Errorf("unknown rebind transaction %q", txnID)
	}
	if txn.State != RebindOpen {
		return fmt.Errorf("rebind transaction %q is %s", txnID, txn.State)
	}
	if index < 0 || index >= len(txn.Moves) {
		return fmt.Errorf("move index %d out of range", index)
	}
	m := txn.Moves[index]
	if m.Page != expected {
		return ErrConflict
	}
	if m.Status == "done" {
		return nil
	}
	page, ok := s.Pages[expected.String()]
	if !ok || page.ID.Generation != expected.Generation || page.Node != m.From {
		return ErrConflict
	}
	page.Node = to
	page.LastBatch = "rebind/" + txnID
	page.UpdatedAt = s.Now().UTC()
	s.Pages[expected.String()] = page
	m.Status = "done"
	m.Error = ""
	txn.Moves[index] = m
	txn.MovedBytes += m.Bytes
	s.RebindTransactions[txnID] = txn
	s.Generation++
	return nil
}

// MarkRebindMoveError records a failed attempt without mutating any page.
func (s *Store) MarkRebindMoveError(txnID string, index int, msg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	txn, ok := s.RebindTransactions[txnID]
	if !ok {
		return fmt.Errorf("unknown rebind transaction %q", txnID)
	}
	if index < 0 || index >= len(txn.Moves) {
		return errors.New("move index out of range")
	}
	m := txn.Moves[index]
	m.Status = "retry"
	m.Error = msg
	txn.Moves[index] = m
	s.RebindTransactions[txnID] = txn
	s.Generation++
	return nil
}

// AllRebindTransactions lists all persisted rebind transactions in id order.
func (s *Store) AllRebindTransactions() []RebindTransaction {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]RebindTransaction, 0, len(s.RebindTransactions))
	for _, txn := range s.RebindTransactions {
		txn.TargetNodes = append([]int(nil), txn.TargetNodes...)
		txn.Moves = append([]RebindMove(nil), txn.Moves...)
		txn.Exceptions = append([]RebindException(nil), txn.Exceptions...)
		out = append(out, txn)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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

func (s *Store) Reserve(r Reservation, cap uint64) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked()
	if r.ID == "" {
		return r, errors.New("reservation id is required")
	}
	if old, ok := s.Reservations[r.ID]; ok {
		return old, nil
	}
	u := s.usageLocked(r.Node, r.Kind)
	if r.Bytes == 0 || u.Used+u.Reserved+r.Bytes > cap {
		return r, fmt.Errorf("capacity exceeded on node %d for %s: used=%d reserved=%d request=%d capacity=%d", r.Node, r.Kind, u.Used, u.Reserved, r.Bytes, cap)
	}
	if r.ExpiresAt.IsZero() {
		r.ExpiresAt = s.Now().UTC().Add(time.Minute)
	}
	s.Reservations[r.ID] = r
	s.Generation++
	return r, nil
}
func (s *Store) ReleaseReservation(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.Reservations[id]; ok {
		delete(s.Reservations, id)
		s.Generation++
	}
}

func (s *Store) CommitPages(reservationID string, pages []Page) ([]Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked()
	r, ok := s.Reservations[reservationID]
	if !ok {
		return nil, fmt.Errorf("unknown or expired reservation %q", reservationID)
	}
	var total uint64
	for _, p := range pages {
		if p.ID.ProcessID != r.ProcessID || p.Node != r.Node || p.Kind != r.Kind {
			return nil, errors.New("page does not match reservation")
		}
		total += p.Bytes
		if _, exists := s.Pages[p.ID.String()]; exists {
			return nil, fmt.Errorf("page %s already exists", p.ID.String())
		}
	}
	if total != r.Bytes {
		return nil, fmt.Errorf("page bytes %d differ from reservation %d", total, r.Bytes)
	}
	now := s.Now().UTC()
	for i := range pages {
		pages[i].Charge = pages[i].Bytes
		pages[i].UpdatedAt = now
		s.Pages[pages[i].ID.String()] = pages[i]
	}
	delete(s.Reservations, reservationID)
	s.Generation++
	return append([]Page(nil), pages...), nil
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
func (s *Store) Usage(node int, kind topology.PageKind) Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked()
	return s.usageLocked(node, kind)
}
func (s *Store) usageLocked(node int, kind topology.PageKind) Usage {
	u := Usage{}
	for _, p := range s.Pages {
		if p.Node == node && p.Kind == kind {
			u.Used += p.Bytes
		}
	}
	for _, r := range s.Reservations {
		if r.Node == node && r.Kind == kind {
			u.Reserved += r.Bytes
		}
	}
	return u
}
func (s *Store) expireLocked() {
	now := s.Now()
	for id, r := range s.Reservations {
		if !r.ExpiresAt.After(now) {
			delete(s.Reservations, id)
		}
	}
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
