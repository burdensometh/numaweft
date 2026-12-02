package ledger

import (
	"sync/atomic"
)

// treapSeed drives deterministic, collision-free treap priorities. Priorities
// only balance the tree — key order, and therefore every planner decision, is
// independent of them. All index mutations happen under Store.mu; the atomic
// keeps the shared stream safe regardless of caller locking.
var treapSeed atomic.Uint32

func init() { treapSeed.Store(0x9e3779b9) }

func nextTreapPriority() uint32 {
	for {
		x := treapSeed.Add(0x6d2b79f5)
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		if x != 0 {
			return x
		}
	}
}

// hotIndex is an incrementally maintained ordering of a process's pages.
//
// The key order is exactly the order the migration planner used to derive with
// a full stable sort: descending Hotness, then ascending page identity. A
// randomized treap (BST ordered by hotKey) keeps inserts, deletes, hotness
// updates and reopen-rebuilds at O(log n) expected cost, while a threshold
// scan visits only the entries that can pass the planner's hotness gate.
type hotIndex struct {
	root *hotNode
	size int
}

type hotNode struct {
	key      hotKey
	priority uint32
	left     *hotNode
	right    *hotNode
}

// hotKey encodes (Hotness desc, PageID asc).
type hotKey struct {
	Hotness uint64
	Page    PageID
}

// less reports whether a must be visited before b: hotter first, ties broken
// by the lexicographic page identity used by the historical stable sort.
func (a hotKey) less(b hotKey) bool {
	if a.Hotness != b.Hotness {
		return a.Hotness > b.Hotness
	}
	return a.Page.String() < b.Page.String()
}

func (h *hotIndex) len() int { return h.size }

func (h *hotIndex) insert(k hotKey) {
	h.root = h.insertNode(h.root, &hotNode{key: k, priority: nextTreapPriority()})
	h.size++
}

func (h *hotIndex) insertNode(root, node *hotNode) *hotNode {
	if root == nil {
		return node
	}
	if node.key.less(root.key) {
		root.left = h.insertNode(root.left, node)
		if root.left.priority > root.priority {
			root = h.rotateRight(root)
		}
	} else {
		root.right = h.insertNode(root.right, node)
		if root.right.priority > root.priority {
			root = h.rotateLeft(root)
		}
	}
	return root
}

func (h *hotIndex) delete(k hotKey) bool {
	var removed bool
	h.root, removed = h.deleteNode(h.root, k)
	if removed {
		h.size--
	}
	return removed
}

func (h *hotIndex) deleteNode(root *hotNode, k hotKey) (*hotNode, bool) {
	if root == nil {
		return nil, false
	}
	switch {
	case k.less(root.key):
		var removed bool
		root.left, removed = h.deleteNode(root.left, k)
		return root, removed
	case root.key.less(k):
		var removed bool
		root.right, removed = h.deleteNode(root.right, k)
		return root, removed
	default:
		root = h.merge(root.left, root.right)
		return root, true
	}
}

func (h *hotIndex) merge(left, right *hotNode) *hotNode {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	if left.priority > right.priority {
		left.right = h.merge(left.right, right)
		return left
	}
	right.left = h.merge(left, right.left)
	return right
}

func (h *hotIndex) rotateRight(node *hotNode) *hotNode {
	pivot := node.left
	node.left = pivot.right
	pivot.right = node
	return pivot
}

func (h *hotIndex) rotateLeft(node *hotNode) *hotNode {
	pivot := node.right
	node.right = pivot.left
	pivot.left = node
	return pivot
}

// upsert keeps the index consistent when a page's hotness changes.
func (h *hotIndex) upsert(old, next hotKey) {
	if old == next {
		return
	}
	h.delete(old)
	h.insert(next)
}

// build constructs an index from an unordered set of keys in O(n) expected
// time using the same maintenance primitives, so reopen semantics match the
// steady-state insert path.
func buildHotIndex(keys []hotKey) *hotIndex {
	h := &hotIndex{}
	for _, k := range keys {
		h.insert(k)
	}
	return h
}

// scan yields keys in planner order. When minHotness > 0, subtrees whose
// hottest entry is already below the threshold are pruned wholesale, so a
// sparse hot set costs O(k log n) rather than an O(n) walk of every page.
func (h *hotIndex) scan(minHotness uint64, yield func(hotKey) bool) {
	var walk func(*hotNode) bool
	walk = func(node *hotNode) bool {
		if node == nil {
			return true
		}
		if minHotness > 0 && node.key.Hotness < minHotness {
			// In-order (descending hotness) means everything to the right
			// is at most this hot; only the left subtree can qualify.
			return walk(node.left)
		}
		if !walk(node.left) {
			return false
		}
		if !yield(node.key) {
			return false
		}
		return walk(node.right)
	}
	walk(h.root)
}
