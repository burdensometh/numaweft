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
	NextGen      uint64                    `json:"next_generation,omitempty"`
	Processes    map[string]Process        `json:"processes"`
	Mappings     map[string]Mapping        `json:"mappings"`
	Pages        map[string]Page           `json:"pages"`
	Groups       map[string]Group          `json:"groups"`
	Reservations map[string]Reservation    `json:"reservations"`
	Batches      map[string]MigrationBatch `json:"batches"`
	Receipts     map[string][]byte         `json:"receipts"`
	Now          func() time.Time          `json:"-"`
}

func New() *Store {
	return &Store{Generation: 1, NextGen: 1, Processes: map[string]Process{}, Mappings: map[string]Mapping{}, Pages: map[string]Page{}, Groups: map[string]Group{}, Reservations: map[string]Reservation{}, Batches: map[string]MigrationBatch{}, Receipts: map[string][]byte{}, Now: time.Now}
}

// newGenerationLocked returns a page generation that has never been used by
// this ledger. Replacement identities (a huge page or a demoted base page) must
// not reuse an earlier generation, otherwise an old migration plan could match
// a page it was never meant to touch.
func (s *Store) newGenerationLocked() uint64 {
	if s.NextGen <= s.Generation {
		s.NextGen = s.Generation
	}
	s.NextGen++
	return s.NextGen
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
	for k, v := range s.Groups {
		o.Groups[k] = v.Clone()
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

// Mapping returns the mapping record for an id.
func (s *Store) Mapping(id string) (Mapping, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.Mappings[id]
	return m, ok
}

// Group returns the promotion record for a group id.
func (s *Store) Group(id string) (Group, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.Groups[id]
	return g.Clone(), ok
}

// GroupsForProcess returns every live promotion group of a process in a stable
// order (mapping id, then start index).
func (s *Store) GroupsForProcess(processID string) []Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Group{}
	for _, g := range s.Groups {
		if processID == "" || g.ProcessID == processID {
			out = append(out, g.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MappingID != out[j].MappingID {
			return out[i].MappingID < out[j].MappingID
		}
		return out[i].Start < out[j].Start
	})
	return out
}

func (s *Store) AllGroups() []Group { return s.GroupsForProcess("") }

// CommitPromote atomically replaces a contiguous, aligned, same-node run of
// base pages with one huge page. The original base pages are released from the
// page ledger and their bytes are no longer charged as base; the huge page is
// charged at its own size. Pinned members are rejected, preventing a fixed page
// from being silently swapped out. Any pending migration moves that reference a
// retired member are blocked so an older plan can never touch the replaced
// pages. The whole operation either applies or leaves the ledger untouched.
func (s *Store) CommitPromote(spec PromoteSpec) (Page, Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if spec.GroupID == "" {
		return Page{}, Group{}, errors.New("group id is required")
	}
	if _, ok := s.Groups[spec.GroupID]; ok {
		return Page{}, Group{}, fmt.Errorf("group %q already exists", spec.GroupID)
	}
	if spec.HugePageSize == 0 || spec.BasePageSize == 0 || spec.HugePageSize%spec.BasePageSize != 0 {
		return Page{}, Group{}, errors.New("invalid promotion page sizes")
	}
	count := spec.HugePageSize / spec.BasePageSize
	if uint64(len(spec.Members)) != count || count == 0 {
		return Page{}, Group{}, fmt.Errorf("promotion needs %d members, got %d", count, len(spec.Members))
	}
	if (spec.Start*spec.BasePageSize)%spec.HugePageSize != 0 {
		return Page{}, Group{}, errors.New("promotion start is not huge-page aligned")
	}
	proc, ok := s.Processes[spec.ProcessID]
	if !ok {
		return Page{}, Group{}, fmt.Errorf("unknown process %q", spec.ProcessID)
	}
	mapping, ok := s.Mappings[spec.MappingID]
	if !ok || mapping.ProcessID != spec.ProcessID {
		return Page{}, Group{}, fmt.Errorf("mapping %q does not belong to process %q", spec.MappingID, spec.ProcessID)
	}
	if mapping.Kind != topology.Base || mapping.PageSize != spec.BasePageSize {
		return Page{}, Group{}, errors.New("promotion source mapping is not a base mapping of the expected page size")
	}
	if !ContainsInt(proc.AllowedNodes, spec.Node) {
		return Page{}, Group{}, fmt.Errorf("node %d is not allowed for process %q", spec.Node, spec.ProcessID)
	}
	members := make([]PageID, 0, count)
	for i := uint64(0); i < count; i++ {
		want := spec.Members[i]
		if want.Index != spec.Start+i || want.ProcessID != spec.ProcessID || want.MappingID != spec.MappingID {
			return Page{}, Group{}, fmt.Errorf("group member %s is out of sequence", want.String())
		}
		key := want.String()
		p, ok := s.Pages[key]
		if !ok {
			return Page{}, Group{}, fmt.Errorf("group member %s is not resident", key)
		}
		if p.ID != want {
			return Page{}, Group{}, fmt.Errorf("group member %s has an unexpected identity", key)
		}
		if p.Kind != topology.Base || p.Bytes != spec.BasePageSize {
			return Page{}, Group{}, fmt.Errorf("group member %s is not a base page", key)
		}
		if p.Node != spec.Node {
			return Page{}, Group{}, fmt.Errorf("group member %s resides on node %d, not %d", key, p.Node, spec.Node)
		}
		if p.Pinned {
			return Page{}, Group{}, fmt.Errorf("group member %s is pinned and cannot be replaced", key)
		}
		members = append(members, p.ID)
	}
	for _, g := range s.Groups {
		if g.MappingID != spec.MappingID || g.ProcessID != spec.ProcessID {
			continue
		}
		if spec.Start < g.Start+uint64(len(g.Members)) && g.Start < spec.Start+count {
			return Page{}, Group{}, fmt.Errorf("promotion span overlaps existing group %q", g.ID)
		}
	}
	u := s.usageLocked(spec.Node, topology.Huge)
	if u.Used+spec.HugePageSize > spec.HugeCapacity {
		return Page{}, Group{}, fmt.Errorf("huge capacity exceeded on node %d: used=%d request=%d capacity=%d", spec.Node, u.Used, spec.HugePageSize, spec.HugeCapacity)
	}
	hugeIndex := spec.Start * spec.BasePageSize / spec.HugePageSize
	hugeID := PageID{ProcessID: spec.ProcessID, MappingID: spec.HugeMappingID, Index: hugeIndex}
	// Look for any resident incarnation at this huge index; a promotion must
	// not silently overwrite an existing huge page. The identity is checked
	// without a generation because generations are unique per incarnation.
	for _, p := range s.Pages {
		if p.ID.ProcessID == spec.ProcessID && p.ID.MappingID == spec.HugeMappingID && p.ID.Index == hugeIndex {
			return Page{}, Group{}, fmt.Errorf("huge page at index %d of %q is already resident", hugeIndex, spec.HugeMappingID)
		}
	}
	if hm, ok := s.Mappings[spec.HugeMappingID]; ok {
		if hm.ProcessID != spec.ProcessID || hm.Kind != topology.Huge || hm.PageSize != spec.HugePageSize {
			return Page{}, Group{}, fmt.Errorf("huge companion mapping %q is incompatible", spec.HugeMappingID)
		}
		if hugeIndex >= hm.Length/spec.HugePageSize {
			return Page{}, Group{}, fmt.Errorf("huge index %d is outside mapping %q", hugeIndex, spec.HugeMappingID)
		}
	} else {
		length := spec.HugeMappingLength
		if length == 0 {
			length = (hugeIndex + 1) * spec.HugePageSize
		}
		if length%spec.HugePageSize != 0 || hugeIndex >= length/spec.HugePageSize {
			return Page{}, Group{}, errors.New("huge companion mapping length does not cover the promoted index")
		}
		s.Mappings[spec.HugeMappingID] = Mapping{ID: spec.HugeMappingID, ProcessID: spec.ProcessID, Kind: topology.Huge, Length: length, PageSize: spec.HugePageSize, CreatedAt: s.Now().UTC()}
	}
	// The companion mapping must cover every huge index already in use, even
	// when the source mapping was only partially resident at the first merge.
	if spec.HugeMappingLength > 0 {
		hm := s.Mappings[spec.HugeMappingID]
		if hm.Length < spec.HugeMappingLength {
			hm.Length = spec.HugeMappingLength
			s.Mappings[spec.HugeMappingID] = hm
		}
	}
	hugeID.Generation = s.newGenerationLocked()
	now := s.Now().UTC()
	var hottest uint64
	for i, m := range members {
		delete(s.Pages, m.String())
		if i < len(spec.Hotness) && spec.Hotness[i] > hottest {
			hottest = spec.Hotness[i]
		}
	}
	hugeID.Generation = s.newGenerationLocked()
	huge := Page{ID: hugeID, Node: spec.Node, Kind: topology.Huge, Bytes: spec.HugePageSize, Hotness: hottest, Charge: spec.HugePageSize, UpdatedAt: now}
	s.Pages[hugeID.String()] = huge
	group := Group{ID: spec.GroupID, ProcessID: spec.ProcessID, MappingID: spec.MappingID, Node: spec.Node, Start: spec.Start, BasePageSize: spec.BasePageSize, Bytes: spec.HugePageSize, Page: hugeID, HugeMapping: spec.HugeMappingID, Members: members, Hotness: append([]uint64(nil), spec.Hotness...), CreatedAt: now, UpdatedAt: now}
	s.Groups[group.ID] = group
	s.blockMovesForMembersLocked(members, spec.GroupID)
	s.recomputeStrandedLocked(spec.ProcessID)
	s.Generation++
	return huge, group.Clone(), nil
}

// CommitDemote splits a live huge page back into its recorded base pages. The
// restored pages receive fresh generations, so plans that referenced either the
// retired base identities or the old huge incarnation cannot match them. A
// pinned huge page is a fixed page and is never split silently.
func (s *Store) CommitDemote(spec DemoteSpec, baseCapacity uint64) (Group, []Page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.Groups[spec.GroupID]
	if !ok {
		return Group{}, nil, fmt.Errorf("unknown group %q", spec.GroupID)
	}
	if g.Page != spec.Expected {
		return Group{}, nil, ErrConflict
	}
	huge, ok := s.Pages[g.Page.String()]
	if !ok || huge.ID.Generation != g.Page.Generation {
		return Group{}, nil, ErrConflict
	}
	if huge.Kind != topology.Huge || huge.Bytes != g.Bytes || huge.Node != g.Node {
		return Group{}, nil, errors.New("group huge page shape changed")
	}
	if huge.Pinned {
		return Group{}, nil, fmt.Errorf("group %q huge page is pinned and cannot be split", g.ID)
	}
	if g.BasePageSize == 0 || g.Bytes%g.BasePageSize != 0 || uint64(len(g.Members))*g.BasePageSize != g.Bytes {
		return Group{}, nil, errors.New("group accounting is inconsistent")
	}
	u := s.usageLocked(g.Node, topology.Base)
	if u.Used+g.Bytes > baseCapacity {
		return Group{}, nil, fmt.Errorf("base capacity exceeded on node %d: used=%d demote=%d capacity=%d", g.Node, u.Used, g.Bytes, baseCapacity)
	}
	now := s.Now().UTC()
	restored := make([]Page, 0, len(g.Members))
	for i, m := range g.Members {
		id := m
		if !spec.Preserve {
			id = PageID{ProcessID: m.ProcessID, MappingID: m.MappingID, Index: m.Index, Generation: s.newGenerationLocked()}
		}
		key := id.String()
		if _, exists := s.Pages[key]; exists {
			return Group{}, nil, fmt.Errorf("restored page %s already exists", key)
		}
		var hot uint64
		if i < len(g.Hotness) {
			hot = g.Hotness[i]
		}
		p := Page{ID: id, Node: g.Node, Kind: topology.Base, Bytes: g.BasePageSize, Hotness: hot, Charge: g.BasePageSize, UpdatedAt: now}
		s.Pages[key] = p
		restored = append(restored, p)
	}
	delete(s.Pages, g.Page.String())
	delete(s.Groups, g.ID)
	s.recomputeStrandedLocked(g.ProcessID)
	s.Generation++
	return g.Clone(), restored, nil
}

// RestoreGroup undoes a demotion after the backend refused the split. It
// removes the freshly restored base pages, reinstalls the group's huge page as
// it was recorded in group.Page, and puts the group back. It is the inverse of
// CommitDemote with Preserve=false and is only used for local rollback.
func (s *Store) RestoreGroup(group Group, restored []Page) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.Groups[group.ID]; ok {
		return fmt.Errorf("group %q is already present", group.ID)
	}
	for _, p := range restored {
		if _, ok := s.Pages[p.ID.String()]; !ok {
			return fmt.Errorf("restored page %s is missing", p.ID.String())
		}
	}
	for _, p := range restored {
		delete(s.Pages, p.ID.String())
	}
	huge := Page{ID: group.Page, Node: group.Node, Kind: topology.Huge, Bytes: group.Bytes, Charge: group.Bytes, UpdatedAt: s.Now().UTC()}
	if _, ok := s.Pages[huge.ID.String()]; ok {
		return fmt.Errorf("huge page %s is already present", huge.ID.String())
	}
	s.Pages[huge.ID.String()] = huge
	s.Groups[group.ID] = group.Clone()
	s.recomputeStrandedLocked(group.ProcessID)
	s.Generation++
	return nil
}

func (s *Store) blockMovesForMembersLocked(members []PageID, groupID string) {
	victims := map[string]bool{}
	for _, m := range members {
		victims[m.String()] = true
	}
	for batchID, b := range s.Batches {
		if b.State == BatchCompleted || b.State == BatchCancelled {
			continue
		}
		changed := false
		for i := range b.Moves {
			m := &b.Moves[i]
			if !victims[m.Page.String()] || m.Status == "done" || m.Status == "blocked" {
				continue
			}
			m.Status = "blocked"
			m.Error = fmt.Sprintf("page replaced by promotion group %s", groupID)
			b.BlockedBytes += m.Bytes
			changed = true
		}
		if changed {
			b.State = BatchBlocked
			b.UpdatedAt = s.Now().UTC()
			s.Batches[batchID] = b
		}
	}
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
	// A promotion group tracks the node its huge page lives on. If the huge
	// page is migrated, the group follows so a later demotion restores the
	// base pages on the node that actually holds the data.
	if page.Kind == topology.Huge {
		for gid, g := range s.Groups {
			if g.Page == expected {
				g.Node = to
				g.UpdatedAt = s.Now().UTC()
				s.Groups[gid] = g
			}
		}
	}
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
