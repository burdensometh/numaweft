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

type Reservation struct {
	ID        string            `json:"id"`
	ProcessID string            `json:"process_id"`
	Node      int               `json:"node"`
	Kind      topology.PageKind `json:"kind"`
	Bytes     uint64            `json:"bytes"`
	ExpiresAt time.Time         `json:"expires_at"`
	Purpose   string            `json:"purpose"`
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

type RebindState string

const (
	RebindOpen      RebindState = "open"
	RebindCommitted RebindState = "committed"
	RebindCancelled RebindState = "cancelled"
)

const (
	RebindReasonPinned     = "pinned"
	RebindReasonNoCapacity = "no-capacity"
)

// RebindMove is one planned page move owned by a rebind transaction.
type RebindMove struct {
	Page   PageID            `json:"page"`
	From   int               `json:"from"`
	To     int               `json:"to"`
	Kind   topology.PageKind `json:"kind"`
	Bytes  uint64            `json:"bytes"`
	Status string            `json:"status"`
	Error  string            `json:"error,omitempty"`
}

// RebindException records a page that the rebind cannot move: pinned pages
// stay as explicit policy exceptions, no-capacity pages block commit until
// the deficit is resolved.
type RebindException struct {
	Page   PageID            `json:"page"`
	Node   int               `json:"node"`
	Kind   topology.PageKind `json:"kind"`
	Bytes  uint64            `json:"bytes"`
	Reason string            `json:"reason"`
}

// RebindTransaction is a preview/commit/cancel transaction for tightening a
// process allowed-node set. The process policy is not touched while the
// transaction stays open; the new policy generation is published only after
// every movable page has reached a target node.
type RebindTransaction struct {
	ID                  string            `json:"id"`
	ProcessID           string            `json:"process_id"`
	TargetNodes         []int             `json:"target_nodes"`
	State               RebindState       `json:"state"`
	PolicyGeneration    uint64            `json:"policy_generation"`
	PublishedGeneration uint64            `json:"published_generation"`
	TopologyEpoch       uint64            `json:"topology_epoch"`
	Moves               []RebindMove      `json:"moves"`
	Exceptions          []RebindException `json:"exceptions"`
	MovableBytes        uint64            `json:"movable_bytes"`
	PinnedBytes         uint64            `json:"pinned_bytes"`
	NoCapacityBytes     uint64            `json:"no_capacity_bytes"`
	AlreadyPlacedBytes  uint64            `json:"already_placed_bytes"`
	AlreadyPlacedCount  int               `json:"already_placed_count"`
	MovedBytes          uint64            `json:"moved_bytes"`
	Reason              string            `json:"reason,omitempty"`
	CreatedAt           time.Time         `json:"created_at"`
	UpdatedAt           time.Time         `json:"updated_at"`
	CommittedAt         time.Time         `json:"committed_at,omitempty"`
}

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
