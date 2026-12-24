package runtime

import (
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
