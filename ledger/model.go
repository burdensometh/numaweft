package ledger

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"numaweft/topology"
)

type ProcessState string

const (
	ProcessActive   ProcessState = "active"
	ProcessDegraded ProcessState = "degraded"
	ProcessStopped  ProcessState = "stopped"
)

type Process struct {
	ID               string       `json:"id"`
	CPUs             []int        `json:"cpus"`
	AllowedNodes     []int        `json:"allowed_nodes"`
	PreferredTiers   []string     `json:"preferred_tiers"`
	State            ProcessState `json:"state"`
	PolicyGeneration uint64       `json:"policy_generation"`
	StrandedBytes    uint64       `json:"stranded_bytes"`
	CreatedAt        time.Time    `json:"created_at"`
}

type Mapping struct {
	ID        string            `json:"id"`
	ProcessID string            `json:"process_id"`
	Kind      topology.PageKind `json:"kind"`
	Length    uint64            `json:"length"`
	PageSize  uint64            `json:"page_size"`
	CreatedAt time.Time         `json:"created_at"`
}

type PageID struct {
	ProcessID  string `json:"process_id"`
	MappingID  string `json:"mapping_id"`
	Index      uint64 `json:"index"`
	Generation uint64 `json:"generation"`
}

func (p PageID) String() string {
	return fmt.Sprintf("%s/%s/%d@%d", p.ProcessID, p.MappingID, p.Index, p.Generation)
}
func ParsePageID(s string) (PageID, error) {
	var p PageID
	if _, err := fmt.Sscanf(s, "%[^/]/%[^/]/%d@%d", &p.ProcessID, &p.MappingID, &p.Index, &p.Generation); err == nil {
		return p, nil
	}
	parts := strings.Split(s, "/")
	if len(parts) != 3 {
		return p, fmt.Errorf("invalid page id %q", s)
	}
	p.ProcessID = parts[0]
	p.MappingID = parts[1]
	if _, err := fmt.Sscanf(parts[2], "%d@%d", &p.Index, &p.Generation); err != nil {
		return p, fmt.Errorf("invalid page id %q", s)
	}
	return p, nil
}

type Page struct {
	ID        PageID            `json:"id"`
	Node      int               `json:"node"`
	Kind      topology.PageKind `json:"kind"`
	Bytes     uint64            `json:"bytes"`
	Pinned    bool              `json:"pinned"`
	Hotness   uint64            `json:"hotness"`
	Charge    uint64            `json:"charge"`
	LastBatch string            `json:"last_batch,omitempty"`
	UpdatedAt time.Time         `json:"updated_at"`
}

// QuoteState tracks the lifecycle of a capacity quote.
// Only QuoteOffered quotes hold capacity against their node/page-kind.
type QuoteState string

const (
	QuoteOffered   QuoteState = "offered"
	QuoteFulfilled QuoteState = "fulfilled"
	QuoteExpired   QuoteState = "expired"
	QuoteReleased  QuoteState = "released"
)

// Quote is a time-bounded capacity offer for one node and page kind.
// An offered quote reserves Bytes so no other allocation can borrow them.
// A quote can be fulfilled at most once; after its deadline the capacity is
// reusable but the quote can never be fulfilled or re-created under its id.
type Quote struct {
	ID           string            `json:"id"`
	ProcessID    string            `json:"process_id"`
	Node         int               `json:"node"`
	Kind         topology.PageKind `json:"kind"`
	Bytes        uint64            `json:"bytes"`
	ExpiresAt    time.Time         `json:"expires_at"`
	Purpose      string            `json:"purpose"`
	State        QuoteState        `json:"state"`
	FulfilledAt  time.Time         `json:"fulfilled_at,omitempty"`
	ReleasedAt   time.Time         `json:"released_at,omitempty"`
	UpdatedAt    time.Time         `json:"updated_at"`
	CreatedAt    time.Time         `json:"created_at"`
	MappingID    string            `json:"mapping_id,omitempty"`
	FulfillBytes uint64            `json:"fulfill_bytes,omitempty"`
}

// HoldsCapacity reports whether the quote still pins node capacity.
func (q Quote) HoldsCapacity(now time.Time) bool {
	return q.State == QuoteOffered && q.ExpiresAt.After(now)
}

// EffectiveState folds deadline-based expiry into the stored state without
// mutating the quote, so read paths can classify an offered-but-stale quote.
func (q Quote) EffectiveState(now time.Time) QuoteState {
	if q.State == QuoteOffered && !q.ExpiresAt.After(now) {
		return QuoteExpired
	}
	return q.State
}

type BatchState string

const (
	BatchPlanned   BatchState = "planned"
	BatchRunning   BatchState = "running"
	BatchBlocked   BatchState = "blocked"
	BatchCompleted BatchState = "completed"
	BatchCancelled BatchState = "cancelled"
	BatchFailed    BatchState = "failed"
)

type Move struct {
	Page    PageID `json:"page"`
	From    int    `json:"from"`
	To      int    `json:"to"`
	Bytes   uint64 `json:"bytes"`
	Status  string `json:"status"`
	Attempt uint32 `json:"attempt"`
	Error   string `json:"error,omitempty"`
}

type MigrationBatch struct {
	ID               string     `json:"id"`
	ProcessID        string     `json:"process_id"`
	TopologyEpoch    uint64     `json:"topology_epoch"`
	PolicyGeneration uint64     `json:"policy_generation"`
	Moves            []Move     `json:"moves"`
	Cursor           int        `json:"cursor"`
	State            BatchState `json:"state"`
	MovedBytes       uint64     `json:"moved_bytes"`
	BlockedBytes     uint64     `json:"blocked_bytes"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

type ChargeKey struct {
	Node int               `json:"node"`
	Kind topology.PageKind `json:"kind"`
}
type Usage struct {
	Used     uint64 `json:"used"`
	Reserved uint64 `json:"reserved"`
}

func SortedInts(in []int) []int { out := append([]int(nil), in...); sort.Ints(out); return out }
func ContainsInt(in []int, v int) bool {
	for _, x := range in {
		if x == v {
			return true
		}
	}
	return false
}
