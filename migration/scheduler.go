package migration

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"numaweft/ledger"
)

type Clock interface{ Now() time.Time }
type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

type Budget struct {
	BytesPerSecond uint64        `json:"bytes_per_second"`
	BurstBytes     uint64        `json:"burst_bytes"`
	MaxConcurrent  int           `json:"max_concurrent"`
	RetryDelay     time.Duration `json:"retry_delay"`
}

func (b Budget) Validate() error {
	if b.BytesPerSecond == 0 {
		return errors.New("bytes_per_second must be positive")
	}
	if b.BurstBytes == 0 {
		return errors.New("burst_bytes must be positive")
	}
	if b.BurstBytes < b.BytesPerSecond/100 {
		return errors.New("burst is too small to make progress")
	}
	if b.MaxConcurrent <= 0 {
		return errors.New("max_concurrent must be positive")
	}
	if b.RetryDelay < 0 {
		return errors.New("retry_delay cannot be negative")
	}
	return nil
}

type QueueItem struct {
	BatchID     string    `json:"batch_id"`
	ProcessID   string    `json:"process_id"`
	Priority    int       `json:"priority"`
	ReadyAt     time.Time `json:"ready_at"`
	SubmittedAt time.Time `json:"submitted_at"`
	Remaining   uint64    `json:"remaining_bytes"`
	Attempts    int       `json:"attempts"`
	LastError   string    `json:"last_error,omitempty"`
	Cancelled   bool      `json:"cancelled"`
}

type TickReceipt struct {
	At           time.Time             `json:"at"`
	TokensBefore uint64                `json:"tokens_before"`
	TokensAfter  uint64                `json:"tokens_after"`
	Selected     []string              `json:"selected"`
	Runs         map[string]RunReceipt `json:"runs"`
	Deferred     []string              `json:"deferred"`
	Completed    []string              `json:"completed"`
	Cancelled    []string              `json:"cancelled"`
}

type Scheduler struct {
	mu         sync.Mutex
	engine     *Engine
	budget     Budget
	clock      Clock
	queue      map[string]QueueItem
	tokens     uint64
	lastRefill time.Time
	running    int
}

func NewScheduler(engine *Engine, budget Budget) (*Scheduler, error) {
	if engine == nil {
		return nil, errors.New("engine is required")
	}
	if err := budget.Validate(); err != nil {
		return nil, err
	}
	now := time.Now()
	return &Scheduler{engine: engine, budget: budget, clock: realClock{}, queue: map[string]QueueItem{}, tokens: budget.BurstBytes, lastRefill: now}, nil
}

func (s *Scheduler) SetClock(c Clock) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c != nil {
		s.clock = c
		s.lastRefill = c.Now()
	}
}

func (s *Scheduler) Submit(batchID string, priority int) (QueueItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item, ok := s.queue[batchID]; ok {
		return item, nil
	}
	b, ok := s.engine.Ledger.Batch(batchID)
	if !ok {
		return QueueItem{}, fmt.Errorf("unknown batch %q", batchID)
	}
	if b.State == ledger.BatchCompleted || b.State == ledger.BatchCancelled {
		return QueueItem{}, fmt.Errorf("batch %q is terminal", batchID)
	}
	var remaining uint64
	for _, move := range b.Moves {
		if move.Status != "done" && move.Status != "blocked" {
			remaining += move.Bytes
		}
	}
	now := s.clock.Now()
	item := QueueItem{BatchID: batchID, ProcessID: b.ProcessID, Priority: priority, ReadyAt: now, SubmittedAt: now, Remaining: remaining}
	s.queue[batchID] = item
	return item, nil
}

func (s *Scheduler) Cancel(batchID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.queue[batchID]
	if !ok {
		return fmt.Errorf("batch %q is not queued", batchID)
	}
	item.Cancelled = true
	s.queue[batchID] = item
	return nil
}

func (s *Scheduler) Tick() TickReceipt {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	s.refill(now)
	out := TickReceipt{At: now, TokensBefore: s.tokens, Runs: map[string]RunReceipt{}}
	items := make([]QueueItem, 0, len(s.queue))
	for _, item := range s.queue {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Priority != items[j].Priority {
			return items[i].Priority > items[j].Priority
		}
		if !items[i].ReadyAt.Equal(items[j].ReadyAt) {
			return items[i].ReadyAt.Before(items[j].ReadyAt)
		}
		if !items[i].SubmittedAt.Equal(items[j].SubmittedAt) {
			return items[i].SubmittedAt.Before(items[j].SubmittedAt)
		}
		return items[i].BatchID < items[j].BatchID
	})
	for _, item := range items {
		if item.Cancelled {
			_, _ = s.engine.Cancel(item.BatchID)
			delete(s.queue, item.BatchID)
			out.Cancelled = append(out.Cancelled, item.BatchID)
			continue
		}
		if item.ReadyAt.After(now) || s.running >= s.budget.MaxConcurrent {
			out.Deferred = append(out.Deferred, item.BatchID)
			continue
		}
		batch, ok := s.engine.Ledger.Batch(item.BatchID)
		if !ok {
			delete(s.queue, item.BatchID)
			continue
		}
		maxMoves := movesWithin(batch, s.tokens)
		if maxMoves == 0 {
			out.Deferred = append(out.Deferred, item.BatchID)
			continue
		}
		s.running++
		run, err := s.engine.Run(RunRequest{BatchID: item.BatchID, MaxMoves: maxMoves, RetryFailures: true})
		s.running--
		out.Selected = append(out.Selected, item.BatchID)
		if err != nil {
			item.Attempts++
			item.LastError = err.Error()
			item.ReadyAt = now.Add(s.budget.RetryDelay)
			s.queue[item.BatchID] = item
			out.Deferred = append(out.Deferred, item.BatchID)
			continue
		}
		out.Runs[item.BatchID] = run
		if run.MovedBytes > s.tokens {
			s.tokens = 0
		} else {
			s.tokens -= run.MovedBytes
		}
		if run.Batch.State == ledger.BatchCompleted || run.Batch.State == ledger.BatchCancelled {
			delete(s.queue, item.BatchID)
			out.Completed = append(out.Completed, item.BatchID)
			continue
		}
		item.Attempts++
		item.Remaining = 0
		blockedOnly := run.Batch.State == ledger.BatchBlocked
		for _, m := range run.Batch.Moves {
			if m.Status == "blocked" {
				continue
			}
			if m.Status != "done" {
				item.Remaining += m.Bytes
				blockedOnly = false
			}
		}
		if blockedOnly {
			// Nothing actionable remains: blocked items stay reported on the
			// batch and it leaves the queue instead of spinning each tick.
			delete(s.queue, item.BatchID)
			out.Completed = append(out.Completed, item.BatchID)
			continue
		}
		if run.Retriable > 0 {
			item.ReadyAt = now.Add(s.budget.RetryDelay)
		}
		s.queue[item.BatchID] = item
	}
	out.TokensAfter = s.tokens
	sort.Strings(out.Completed)
	sort.Strings(out.Cancelled)
	return out
}

func (s *Scheduler) refill(now time.Time) {
	if now.Before(s.lastRefill) {
		s.lastRefill = now
		return
	}
	elapsed := now.Sub(s.lastRefill)
	if elapsed <= 0 {
		return
	}
	add := uint64(float64(s.budget.BytesPerSecond) * elapsed.Seconds())
	if add > s.budget.BurstBytes-s.tokens {
		s.tokens = s.budget.BurstBytes
	} else {
		s.tokens += add
	}
	s.lastRefill = now
}
func movesWithin(b ledger.MigrationBatch, tokens uint64) int {
	count := 0
	for _, m := range b.Moves {
		if m.Status == "done" || m.Status == "blocked" {
			continue
		}
		if m.Bytes > tokens {
			break
		}
		tokens -= m.Bytes
		count++
	}
	return count
}

func (s *Scheduler) Queue() []QueueItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]QueueItem, 0, len(s.queue))
	for _, v := range s.queue {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BatchID < out[j].BatchID })
	return out
}
