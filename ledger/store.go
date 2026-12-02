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
	mu           sync.RWMutex
	Generation   uint64                    `json:"generation"`
	Processes    map[string]Process        `json:"processes"`
	Mappings     map[string]Mapping        `json:"mappings"`
	Pages        map[string]Page           `json:"pages"`
	Reservations map[string]Reservation    `json:"reservations"`
	Batches      map[string]MigrationBatch `json:"batches"`
	Receipts     map[string][]byte         `json:"receipts"`
	Now          func() time.Time          `json:"-"`

	// hotIndexes and pageCounts are derived state, rebuilt from Pages. They
	// never participate in snapshots: the persisted format stays unchanged and
	// reopen reconstructs identical indexes from the canonical page records.
	hotIndexes map[string]*hotIndex `json:"-"`
	pageCounts map[string]int       `json:"-"`
}

func New() *Store {
	return &Store{Generation: 1, Processes: map[string]Process{}, Mappings: map[string]Mapping{}, Pages: map[string]Page{}, Reservations: map[string]Reservation{}, Batches: map[string]MigrationBatch{}, Receipts: map[string][]byte{}, hotIndexes: map[string]*hotIndex{}, pageCounts: map[string]int{}, Now: time.Now}
}

// rebuildHotIndexesLocked reconstructs the incremental hotness indexes from
// scratch. Used by clone and snapshot reopen, where no derived state exists.
func (s *Store) rebuildHotIndexesLocked() {
	s.hotIndexes = map[string]*hotIndex{}
	s.pageCounts = map[string]int{}
	keys := map[string][]hotKey{}
	for _, p := range s.Pages {
		proc := p.ID.ProcessID
		s.pageCounts[proc]++
		keys[proc] = append(keys[proc], hotKey{Hotness: p.Hotness, Page: p.ID})
	}
	for proc, ks := range keys {
		s.hotIndexes[proc] = buildHotIndex(ks)
	}
}

func (s *Store) indexPageLocked(p Page) {
	proc := p.ID.ProcessID
	idx := s.hotIndexes[proc]
	if idx == nil {
		idx = &hotIndex{}
		s.hotIndexes[proc] = idx
	}
	idx.insert(hotKey{Hotness: p.Hotness, Page: p.ID})
	s.pageCounts[proc]++
}

func (s *Store) unindexPageLocked(p Page) {
	proc := p.ID.ProcessID
	if idx := s.hotIndexes[proc]; idx != nil && idx.delete(hotKey{Hotness: p.Hotness, Page: p.ID}) {
		s.pageCounts[proc]--
	}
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
	for k, v := range s.Receipts {
		o.Receipts[k] = append([]byte(nil), v...)
	}
	o.rebuildHotIndexesLocked()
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
	if idx := s.hotIndexes[id.ProcessID]; idx != nil {
		idx.upsert(hotKey{Hotness: p.Hotness, Page: p.ID}, hotKey{Hotness: hot, Page: p.ID})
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
		s.indexPageLocked(pages[i])
	}
	delete(s.Reservations, reservationID)
	s.Generation++
	return append([]Page(nil), pages...), nil
}

// ReleasePages removes committed pages from the ledger and keeps the hotness
// index consistent. It is the free path that pairs with CommitPages. A page
// referenced by any non-terminal batch cannot be released: an in-flight or
// blocked migration still holds its identity, so callers must complete or
// cancel that batch first. Missing entries are reported rather than silently
// ignored.
func (s *Store) ReleasePages(ids []PageID) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		page, ok := s.Pages[id.String()]
		if !ok {
			return 0, fmt.Errorf("unknown page %s", id.String())
		}
		for batchID, b := range s.Batches {
			if b.State == BatchCompleted || b.State == BatchCancelled {
				continue
			}
			for i := range b.Moves {
				if b.Moves[i].Page == page.ID {
					return 0, fmt.Errorf("page %s is held by active batch %q", id.String(), batchID)
				}
			}
		}
	}
	released := 0
	for _, id := range ids {
		page, ok := s.Pages[id.String()]
		if !ok {
			continue
		}
		s.unindexPageLocked(page)
		delete(s.Pages, id.String())
		released++
		s.Generation++
	}
	return released, nil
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

// PageCount returns the number of live pages owned by a process. It is
// maintained by the hotness index, so it answers the planner's "considered"
// total without walking the page table.
func (s *Store) PageCount(processID string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pageCounts[processID]
}

// HotPagesForProcess returns the process's pages in planner order (hotness
// descending, page identity ascending) using the incremental index. When
// minHotness is positive, subtrees below the threshold are pruned without
// being visited, so a sparse hot set costs proportional to the matching pages
// rather than to the whole process. A zero threshold yields every page.
func (s *Store) HotPagesForProcess(processID string, minHotness uint64) []Page {
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx := s.hotIndexes[processID]
	if idx == nil {
		return []Page{}
	}
	// A sparse threshold match must not pay for a full-table-sized backing
	// array; append growth is cheap for the few qualifying pages, while the
	// full-scan case still converges after a handful of reallocations.
	out := make([]Page, 0, min(idx.len(), 64))
	idx.scan(minHotness, func(k hotKey) bool {
		if p, ok := s.Pages[k.Page.String()]; ok {
			out = append(out, p)
		}
		return true
	})
	return out
}

// HotIndexStats reports how many treap nodes a threshold scan touches for the
// process, alongside the number of index entries it would yield. It exists to
// make the incremental-query access savings observable without changing plan
// receipts; both numbers come from the same scan primitive used by
// HotPagesForProcess.
func (s *Store) HotIndexStats(processID string, minHotness uint64) (entries int, visits int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	idx := s.hotIndexes[processID]
	if idx == nil {
		return 0, 0
	}
	var walk func(*hotNode)
	walk = func(node *hotNode) {
		if node == nil {
			return
		}
		visits++
		if minHotness > 0 && node.key.Hotness < minHotness {
			walk(node.left)
			return
		}
		walk(node.left)
		entries++
		walk(node.right)
	}
	walk(idx.root)
	return entries, visits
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
