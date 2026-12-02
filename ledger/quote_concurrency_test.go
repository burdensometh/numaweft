package ledger_test

import (
	"sync"
	"testing"

	"numaweft/internal/testkit"
	"numaweft/ledger"
	"numaweft/topology"
)

// TestConcurrentQuotesNeverOversellCapacity hammers a node whose base capacity
// holds exactly N page-sized quotes from many goroutines. The number of
// successful offers must never exceed capacity, and once the dust settles the
// used-plus-reserved total must be within the node's capacity.
func TestConcurrentQuotesNeverOversellCapacity(t *testing.T) {
	svc := testkit.Service()
	l := svc.Ledger()
	if err := l.RegisterProcess(ledger.Process{ID: "p", AllowedNodes: []int{0}}); err != nil {
		t.Fatal(err)
	}
	capacity := testkit.Topology().Nodes[0].Capacity[topology.Base]
	pageSize := testkit.Topology().Nodes[0].PageSize[topology.Base]
	slots := capacity / pageSize

	const workers = 16
	var wg sync.WaitGroup
	var success, rejected int64
	var mu sync.Mutex
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < int(slots); i++ {
				id := quoteID(w, i)
				_, err := l.CreateQuote(ledger.Quote{ID: id, ProcessID: "p", Node: 0, Kind: topology.Base, Bytes: pageSize}, capacity)
				mu.Lock()
				if err == nil {
					success++
				} else {
					rejected++
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	if success != int64(slots) {
		t.Fatalf("successful quotes=%d expected exactly %d (rejected=%d)", success, slots, rejected)
	}
	u := l.Usage(0, topology.Base)
	if u.Used+u.Reserved > capacity {
		t.Fatalf("oversold: used=%d reserved=%d capacity=%d", u.Used, u.Reserved, capacity)
	}
	if u.Reserved != capacity {
		t.Fatalf("reserved=%d expected full capacity %d", u.Reserved, capacity)
	}
}

func quoteID(w, i int) string {
	return "q-" + itoa(w) + "-" + itoa(i)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for n > 0 {
		pos--
		b[pos] = byte('0' + n%10)
		n /= 10
	}
	return string(b[pos:])
}
