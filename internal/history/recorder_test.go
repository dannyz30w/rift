package history

import (
	"sync"
	"testing"
)

func TestMonotonicClockConcurrentAtomic(t *testing.T) {
	clk := NewMonotonicClock()
	const goroutines = 8
	const perG = 200
	results := make([][]int64, goroutines)

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			arr := make([]int64, perG)
			for i := 0; i < perG; i++ {
				arr[i] = clk.Now()
			}
			results[idx] = arr
		}(g)
	}
	wg.Wait()

	seen := make(map[int64]bool, goroutines*perG)
	for g := 0; g < goroutines; g++ {
		for i := 0; i < perG; i++ {
			ts := results[g][i]
			if i > 0 && ts <= results[g][i-1] {
				t.Fatalf("non-monotonic timestamp on goroutine %d: %d <= %d", g, ts, results[g][i-1])
			}
			if seen[ts] {
				t.Fatalf("duplicate timestamp %d across concurrent callers", ts)
			}
			seen[ts] = true
		}
	}
}
