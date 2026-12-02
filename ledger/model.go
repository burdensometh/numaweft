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

// Group records that a set of base pages in one mapping was replaced by a
// single huge page. Members holds the identities that were retired; Page holds
// the huge page that took their place. A group only exists while the huge page
// is resident; demotion removes the group and restores base pages with fresh
// generations so stale migration plans cannot match either shape.
type Group struct {
	ID           string    `json:"id"`
	ProcessID    string    `json:"process_id"`
	MappingID    string    `json:"mapping_id"`
	Node         int       `json:"node"`
	Start        uint64    `json:"start_index"`
	BasePageSize uint64    `json:"base_page_size"`
	Bytes        uint64    `json:"bytes"`
	Page         PageID    `json:"page"`
	HugeMapping  string    `json:"huge_mapping"`
	Members      []PageID  `json:"members"`
	Hotness      []uint64  `json:"member_hotness,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

func (g Group) Clone() Group {
	g.Members = append([]PageID(nil), g.Members...)
	g.Hotness = append([]uint64(nil), g.Hotness...)
	return g
}

// PromoteSpec is the fully validated description of a base-to-huge merge.
// The store re-checks every precondition under its lock so a concurrent
// mutation between planning and commit cannot slip through.
type PromoteSpec struct {
	GroupID           string
	ProcessID         string
	MappingID         string
	Start             uint64
	Members           []PageID
	Node              int
	BasePageSize      uint64
	HugePageSize      uint64
	HugeMappingID     string
	HugeMappingLength uint64
	HugeIndex         uint64
	HugeCapacity      uint64
	Hotness           []uint64
}

// DemoteSpec identifies the huge page incarnation that may be split back into
// its original base pages. Preserve restores the exact original identities
// (used for a promotion rollback); a normal demotion assigns fresh generations
// so stale plans cannot match the restored pages.
type DemoteSpec struct {
	GroupID  string
	Expected PageID
	Preserve bool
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
