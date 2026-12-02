package ledger

import (
	"fmt"
	"sort"
	"testing"
)

func refID(i int) PageID {
	return PageID{ProcessID: "p", MappingID: "m", Index: uint64(i), Generation: 1}
}

func plannerOrder(pages []Page) []Page {
	out := append([]Page(nil), pages...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Hotness != out[j].Hotness {
			return out[i].Hotness > out[j].Hotness
		}
		return out[i].ID.String() < out[j].ID.String()
	})
	return out
}

// TestHotIndexMatchesStableSort is the per-entry identity/order contract: the
// incremental treap must produce exactly what the historical full stable
// sort produced, including hotness ties and threshold pruning.
func TestHotIndexMatchesStableSort(t *testing.T) {
	hotness := []uint64{0, 5, 5, 9, 1, 9, 0, 7, 5, 12, 3, 7, 12, 0, 4}
	pages := make([]Page, len(hotness))
	keys := make([]hotKey, len(hotness))
	for i, h := range hotness {
		pages[i] = Page{ID: refID(i), Hotness: h, Bytes: 4096}
		keys[i] = hotKey{Hotness: h, Page: refID(i)}
	}
	idx := buildHotIndex(keys)
	if idx.len() != len(pages) {
		t.Fatalf("size=%d want %d", idx.len(), len(pages))
	}
	want := plannerOrder(pages)
	var got []hotKey
	idx.scan(0, func(k hotKey) bool { got = append(got, k); return true })
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d", len(got), len(want))
	}
	for i, w := range want {
		if got[i].Page != w.ID || got[i].Hotness != w.Hotness {
			t.Fatalf("position %d: got %+v want %+v", i, got[i], hotKey{Hotness: w.Hotness, Page: w.ID})
		}
	}
	// Threshold queries skip every cold entry and preserve relative order.
	for _, min := range []uint64{1, 5, 6, 9, 13} {
		var got []hotKey
		idx.scan(min, func(k hotKey) bool { got = append(got, k); return true })
		var wantKeys []hotKey
		for _, w := range want {
			if w.Hotness >= min {
				wantKeys = append(wantKeys, hotKey{Hotness: w.Hotness, Page: w.ID})
			}
		}
		if len(got) != len(wantKeys) {
			t.Fatalf("min=%d len=%d want %d", min, len(got), len(wantKeys))
		}
		for i := range wantKeys {
			if got[i] != wantKeys[i] {
				t.Fatalf("min=%d position %d: got %+v want %+v", min, i, got[i], wantKeys[i])
			}
		}
	}
}

func TestHotIndexUpsertAndDelete(t *testing.T) {
	idx := &hotIndex{}
	for i := 0; i < 50; i++ {
		idx.insert(hotKey{Hotness: uint64(i % 7), Page: refID(i)})
	}
	if idx.len() != 50 {
		t.Fatalf("size=%d", idx.len())
	}
	// Re-key some entries the way SetHotness does; counts must stay constant.
	for i := 0; i < 50; i += 3 {
		old := hotKey{Hotness: uint64(i % 7), Page: refID(i)}
		next := hotKey{Hotness: uint64(100 + i), Page: refID(i)}
		idx.upsert(old, next)
	}
	if idx.len() != 50 {
		t.Fatalf("size after upsert=%d", idx.len())
	}
	// Delete every entry; remaining scans must be empty and deletes idempotent.
	deleted := 0
	for i := 0; i < 50; i++ {
		h := uint64(i % 7)
		if i%3 == 0 {
			h = uint64(100 + i)
		}
		if idx.delete(hotKey{Hotness: h, Page: refID(i)}) {
			deleted++
		}
	}
	if deleted != 50 || idx.len() != 0 {
		t.Fatalf("deleted=%d size=%d", deleted, idx.len())
	}
	var n int
	idx.scan(0, func(hotKey) bool { n++; return true })
	if n != 0 {
		t.Fatalf("scan after drain visited %d", n)
	}
	if idx.delete(hotKey{Hotness: 1, Page: refID(0)}) {
		t.Fatal("delete of missing key reported success")
	}
}

// TestStoreHotIndexLifecycle covers the four maintenance points named in the
// design: allocation commit, hotness update, release and reopen.
func TestStoreHotIndexLifecycle(t *testing.T) {
	s := New()
	if err := s.RegisterProcess(Process{ID: "p", AllowedNodes: []int{0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateMapping(Mapping{ID: "m", ProcessID: "p", Kind: "base", Length: 8 * 4096, PageSize: 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(Reservation{ID: "r", ProcessID: "p", Node: 0, Kind: "base", Bytes: 8 * 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	pages := make([]Page, 8)
	for i := range pages {
		pages[i] = Page{ID: refID(i), Node: 0, Kind: "base", Bytes: 4096, Hotness: uint64(10 - i)}
	}
	if _, err := s.CommitPages("r", pages); err != nil {
		t.Fatal(err)
	}
	if got := s.PageCount("p"); got != 8 {
		t.Fatalf("page count=%d", got)
	}
	// Hotness update must reorder the index without changing its size.
	if err := s.SetHotness(refID(7), 999); err != nil {
		t.Fatal(err)
	}
	hot := s.HotPagesForProcess("p", 0)
	if len(hot) != 8 || hot[0].ID != refID(7) || hot[0].Hotness != 999 {
		t.Fatalf("reorder failed: %+v", hot)
	}
	entries, _ := s.HotIndexStats("p", 500)
	if entries != 1 {
		t.Fatalf("threshold entries=%d want 1", entries)
	}
	// Release keeps index and page table in agreement.
	if _, err := s.ReleasePages([]PageID{refID(0), refID(3)}); err != nil {
		t.Fatal(err)
	}
	if got := s.PageCount("p"); got != 6 {
		t.Fatalf("page count after release=%d", got)
	}
	for _, q := range s.HotPagesForProcess("p", 0) {
		if q.ID == refID(0) || q.ID == refID(3) {
			t.Fatalf("released page still indexed: %s", q.ID.String())
		}
	}
	if _, err := s.ReleasePages([]PageID{refID(0)}); err == nil {
		t.Fatal("expected error releasing an unknown page")
	}
	// A non-terminal batch holds its pages against release.
	b := MigrationBatch{ID: "b", ProcessID: "p", State: BatchPlanned, Moves: []Move{{Page: refID(1), From: 0, To: 1, Bytes: 4096, Status: "pending"}}}
	if err := s.PutBatch(b); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReleasePages([]PageID{refID(1)}); err == nil {
		t.Fatal("expected active batch to block release")
	}
	b.State = BatchCancelled
	if err := s.UpdateBatch(b); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReleasePages([]PageID{refID(1)}); err != nil {
		t.Fatalf("cancelled batch must release its hold: %v", err)
	}
}

// TestHotIndexRebuildEquivalent asserts reopen-style reconstruction and clone
// produce an index indistinguishable from the incrementally maintained one.
func TestHotIndexRebuildEquivalent(t *testing.T) {
	s := New()
	if err := s.RegisterProcess(Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateMapping(Mapping{ID: "m", ProcessID: "p", Kind: "base", Length: 6 * 4096, PageSize: 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(Reservation{ID: "r", ProcessID: "p", Node: 0, Kind: "base", Bytes: 6 * 4096}, 1<<20); err != nil {
		t.Fatal(err)
	}
	pages := make([]Page, 6)
	for i := range pages {
		pages[i] = Page{ID: refID(i), Node: 0, Kind: "base", Bytes: 4096, Hotness: uint64((i * 3) % 5)}
	}
	if _, err := s.CommitPages("r", pages); err != nil {
		t.Fatal(err)
	}
	_ = s.SetHotness(refID(2), 42)
	live := s.HotPagesForProcess("p", 0)

	s.mu.Lock()
	s.rebuildHotIndexesLocked()
	s.mu.Unlock()
	rebuilt := s.HotPagesForProcess("p", 0)
	if len(rebuilt) != len(live) {
		t.Fatalf("rebuilt len=%d want %d", len(rebuilt), len(live))
	}
	for i := range live {
		if rebuilt[i].ID != live[i].ID || rebuilt[i].Hotness != live[i].Hotness {
			t.Fatalf("rebuild mismatch at %d: %+v vs %+v", i, rebuilt[i], live[i])
		}
	}
	clone := s.Clone()
	if got := clone.PageCount("p"); got != len(live) {
		t.Fatalf("clone count=%d", got)
	}
	cloned := clone.HotPagesForProcess("p", 7)
	if len(cloned) != 1 || cloned[0].ID != refID(2) {
		t.Fatalf("clone threshold query wrong: %+v", cloned)
	}
}

// TestHotIndexPruneVisitsSparseSet makes the access-count guarantee concrete:
// with one hot page among thousands of cold ones, a threshold scan must walk a
// logarithmic spine instead of the whole table.
func TestHotIndexPruneVisitsSparseSet(t *testing.T) {
	const total = 4096
	s := New()
	if err := s.RegisterProcess(Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateMapping(Mapping{ID: "m", ProcessID: "p", Kind: "base", Length: total * 4096, PageSize: 4096}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(Reservation{ID: "r", ProcessID: "p", Node: 0, Kind: "base", Bytes: total * 4096}, total*4096); err != nil {
		t.Fatal(err)
	}
	pages := make([]Page, total)
	for i := range pages {
		pages[i] = Page{ID: refID(i), Node: 0, Kind: "base", Bytes: 4096}
	}
	hot := refID(total / 2)
	pages[total/2].Hotness = 1000
	if _, err := s.CommitPages("r", pages); err != nil {
		t.Fatal(err)
	}
	entries, visits := s.HotIndexStats("p", 1000)
	if entries != 1 {
		t.Fatalf("entries=%d want 1", entries)
	}
	bound := 80 // ~2 * log2(4096) + slack
	if visits > bound {
		t.Fatalf("visits=%d exceed sparse bound %d (full scan would be %d)", visits, bound, total)
	}
	if visits >= total {
		t.Fatalf("threshold scan degenerated to a full scan: %d", visits)
	}
	// A zero threshold remains a complete walk: nothing is silently dropped.
	all, allVisits := s.HotIndexStats("p", 0)
	if all != total || allVisits != total {
		t.Fatalf("full scan entries=%d visits=%d want %d", all, allVisits, total)
	}
	if len(s.HotPagesForProcess("p", 1000)) != 1 || s.HotPagesForProcess("p", 1000)[0].ID != hot {
		t.Fatal("threshold query did not return exactly the hot page")
	}
}

func TestHotIndexUnknownProcess(t *testing.T) {
	s := New()
	if got := s.HotPagesForProcess("ghost", 0); len(got) != 0 {
		t.Fatalf("unknown process pages=%v", got)
	}
	if entries, visits := s.HotIndexStats("ghost", 1); entries != 0 || visits != 0 {
		t.Fatalf("unknown process stats=%d,%d", entries, visits)
	}
	if got := s.PageCount("ghost"); got != 0 {
		t.Fatalf("unknown process count=%d", got)
	}
}

func TestHotKeyOrdering(t *testing.T) {
	a := hotKey{Hotness: 9, Page: refID(1)}
	b := hotKey{Hotness: 9, Page: refID(2)}
	c := hotKey{Hotness: 10, Page: refID(9)}
	if !a.less(b) || b.less(a) || !c.less(a) {
		t.Fatalf("ordering violated: a<b=%v b<a=%v c<a=%v", a.less(b), b.less(a), c.less(a))
	}
	if a.less(a) {
		t.Fatal("distinct identity required for strict ordering")
	}
	if got := fmt.Sprintf("%s", a.Page.String()); got == "" {
		t.Fatal("page identity string empty")
	}
}
