package residency

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type Sample struct {
	ProcessID  string        `json:"process_id"`
	Sequence   uint64        `json:"sequence"`
	CapturedAt time.Time     `json:"captured_at"`
	Pages      []Observation `json:"pages"`
	Complete   bool          `json:"complete"`
	Source     string        `json:"source"`
}
type SampleDecision struct {
	Accepted         bool   `json:"accepted"`
	ReplacedSequence uint64 `json:"replaced_sequence,omitempty"`
	Reason           string `json:"reason"`
	MissingPages     int    `json:"missing_pages"`
	Bytes            uint64 `json:"bytes"`
}
type Sampler struct {
	mu     sync.RWMutex
	latest map[string]Sample
	maxAge time.Duration
	now    func() time.Time
}

func NewSampler(maxAge time.Duration) *Sampler {
	if maxAge <= 0 {
		maxAge = time.Minute
	}
	return &Sampler{latest: map[string]Sample{}, maxAge: maxAge, now: time.Now}
}
func (s *Sampler) Accept(sample Sample, expectedPages int) (SampleDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sample.ProcessID == "" {
		return SampleDecision{}, errors.New("process id is required")
	}
	if sample.Sequence == 0 {
		return SampleDecision{}, errors.New("sample sequence must be positive")
	}
	if sample.CapturedAt.IsZero() {
		return SampleDecision{}, errors.New("capture time is required")
	}
	if sample.CapturedAt.After(s.now().Add(time.Second)) {
		return SampleDecision{}, errors.New("sample is from the future")
	}
	seen := map[string]bool{}
	var bytes uint64
	for _, p := range sample.Pages {
		if p.Page.ProcessID != sample.ProcessID {
			return SampleDecision{}, fmt.Errorf("page %s belongs to another process", p.Page.String())
		}
		if seen[p.Page.String()] {
			return SampleDecision{}, fmt.Errorf("duplicate page %s", p.Page.String())
		}
		seen[p.Page.String()] = true
		bytes += p.Bytes
	}
	prior, ok := s.latest[sample.ProcessID]
	if ok && sample.Sequence <= prior.Sequence {
		return SampleDecision{Accepted: false, ReplacedSequence: prior.Sequence, Reason: "stale-sequence", Bytes: bytes}, nil
	}
	if ok && sample.CapturedAt.Before(prior.CapturedAt) {
		return SampleDecision{Accepted: false, ReplacedSequence: prior.Sequence, Reason: "stale-capture-time", Bytes: bytes}, nil
	}
	sample.Pages = append([]Observation(nil), sample.Pages...)
	sort.Slice(sample.Pages, func(i, j int) bool { return sample.Pages[i].Page.String() < sample.Pages[j].Page.String() })
	sample.Complete = expectedPages < 0 || len(sample.Pages) == expectedPages
	s.latest[sample.ProcessID] = sample
	missing := 0
	if expectedPages > len(sample.Pages) {
		missing = expectedPages - len(sample.Pages)
	}
	reason := "accepted-complete"
	if !sample.Complete {
		reason = "accepted-partial"
	}
	return SampleDecision{Accepted: true, ReplacedSequence: prior.Sequence, Reason: reason, MissingPages: missing, Bytes: bytes}, nil
}
func (s *Sampler) Latest(processID string) (Sample, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sample, ok := s.latest[processID]
	sample.Pages = append([]Observation(nil), sample.Pages...)
	return sample, ok
}
func (s *Sampler) Fresh(processID string) (Sample, error) {
	sample, ok := s.Latest(processID)
	if !ok {
		return Sample{}, errors.New("no residency sample")
	}
	age := s.now().Sub(sample.CapturedAt)
	if age < 0 {
		age = 0
	}
	if age > s.maxAge {
		return Sample{}, fmt.Errorf("residency sample is stale by %s", age-s.maxAge)
	}
	if !sample.Complete {
		return Sample{}, errors.New("latest residency sample is incomplete")
	}
	return sample, nil
}
func (s *Sampler) Processes() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.latest))
	for id := range s.latest {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
func (s *Sampler) DropBefore(sequence uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, sample := range s.latest {
		if sample.Sequence < sequence {
			delete(s.latest, id)
			n++
		}
	}
	return n
}
