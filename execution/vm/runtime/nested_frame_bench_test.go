package runtime

import (
	"errors"
	"fmt"
	"math"
	goruntime "runtime"
	"sync"
	"testing"

	"github.com/erigontech/erigon/execution/vm"
)

// BenchmarkNestedFrameParallelColdPool runs one tx per worker at once after GC emptied the frame pool, like a block on fresh exec workers.
func BenchmarkNestedFrameParallelColdPool(b *testing.B) {
	for _, gc := range []bool{false, true} {
		b.Run(map[bool]string{false: "warm", true: "cold"}[gc], func(b *testing.B) {
			envs := make([]*nestedFrameEnv, 10)
			for i := range envs {
				envs[i] = newNestedFrameEnv(b, 251, 3, vm.GAS, vm.GAS, vm.SSTORE)
				envs[i].requireDepth(b, 251)
			}
			for b.Loop() {
				if gc {
					b.StopTimer()
					goruntime.GC()
					goruntime.GC()
					b.StartTimer()
				}
				var wg sync.WaitGroup
				for _, e := range envs {
					wg.Go(func() { e.run(b) })
				}
				wg.Wait()
			}
		})
	}
}

// BenchmarkNestedFrameFreshGoroutine runs a call chain on a new goroutine per iteration, as an exec worker
// does per block, so stack growth is paid each time. stack-B is the goroutine's stack after the chain returned.
func BenchmarkNestedFrameFreshGoroutine(b *testing.B) {
	for _, depth := range []uint16{8, 64, 256, 1000} {
		b.Run(fmt.Sprintf("depth-%d", depth), func(b *testing.B) {
			e := newNestedFrameEnv(b, depth, 3, vm.GAS, vm.POP)
			// The leaf gets about 200k gas after 63/64 of the gas went down each level.
			e.cfg.GasLimit = uint64(200_000 * math.Pow(64.0/63.0, float64(depth)))
			e.requireDepth(b, depth)
			var err error
			stack := stackAfter(func() { err = errors.Join(err, e.call()) })
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan error)
			for b.Loop() {
				go func() { done <- e.call() }()
				if err := <-done; err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(stack), "stack-B")
		})
	}
}

// stackAfter runs f on a new goroutine and returns how much the goroutine stacks grew while it is
// parked after f. StackInuse counts all goroutines, so it takes the largest of three tries and
// counts a shrink as no growth.
func stackAfter(f func()) uint64 {
	var grown int64
	for range 3 {
		var ms goruntime.MemStats
		goruntime.GC()
		idle, ran, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() { idle <- struct{}{}; <-release }()
		<-idle
		goruntime.ReadMemStats(&ms)
		base := int64(ms.StackInuse)
		go func() { f(); ran <- struct{}{}; <-release }()
		<-ran
		goruntime.ReadMemStats(&ms)
		grown = max(grown, int64(ms.StackInuse)-base)
		close(release)
	}
	return uint64(grown)
}
