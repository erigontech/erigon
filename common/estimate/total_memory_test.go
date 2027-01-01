package estimate

import (
	"errors"
	"math"
	"runtime/debug"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A limit this process derives from TotalMemory must not narrow the budget that
// sized the caches. TotalMemory is process-cached, so this has to be the first
// call in the binary; the totalMemoryCached guard fails loudly if it is not.
func TestTotalMemoryIgnoresLimitInstalledAfterStartup(t *testing.T) {
	require.Zero(t, totalMemoryCached, "must be the first TotalMemory call in this binary")

	const tiny = int64(1 << 20)
	prev := debug.SetMemoryLimit(tiny)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	require.Greater(t, TotalMemory(), uint64(tiny),
		"a limit installed after startup must not shrink the memory budget")
}

func TestMemoryBound(t *testing.T) {
	const gb = uint64(1 << 30)
	for _, tc := range []struct {
		name   string
		bounds []uint64
		want   uint64
	}{
		{"tightest wins", []uint64{8 * gb, 4 * gb, 6 * gb}, 4 * gb},
		{"failed probe is not a bound", []uint64{0, 4 * gb, 0}, 4 * gb},
		{"every probe failed", []uint64{0, 0, 0}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, memoryBound(tc.bounds...))
		})
	}
}

// probeMemoryWith reruns the memory probes with the startup GOMEMLIMIT and the cgroup probes replaced.
func probeMemoryWith(t *testing.T, goMemLimit int64, leaf func() (uint64, error), pageCache func(uint64) (uint64, error)) (total, pageCacheMemory uint64) {
	t.Helper()
	savedLimit, savedLeaf, savedPageCache := startupGoMemLimit, cgroupsLeafLimit, cgroupsPageCacheLimit
	t.Cleanup(func() {
		startupGoMemLimit, cgroupsLeafLimit, cgroupsPageCacheLimit, totalMemoryOnce = savedLimit, savedLeaf, savedPageCache, sync.Once{}
		totalMemoryCached, pageCacheMemoryCached = 0, 0
	})
	startupGoMemLimit, cgroupsLeafLimit, cgroupsPageCacheLimit, totalMemoryOnce = goMemLimit, leaf, pageCache, sync.Once{}
	return TotalMemory(), PageCacheMemory()
}

func TestPageCacheMemoryIgnoresStartupGoMemLimit(t *testing.T) {
	const tiny = int64(1 << 20)
	_, want := probeMemoryWith(t, math.MaxInt64, cgroupsMemoryLimit, cgroupsPageCacheMemoryLimit)
	total, pageCache := probeMemoryWith(t, tiny, cgroupsMemoryLimit, cgroupsPageCacheMemoryLimit)
	require.Equal(t, uint64(tiny), total)
	require.Equal(t, want, pageCache)
}

func TestPageCacheMemoryTakesTheCgroupWalk(t *testing.T) {
	const mb = uint64(1 << 20)
	noWalk := func(uint64) (uint64, error) { return 0, errors.New("no cgroup") }
	_, system := probeMemoryWith(t, math.MaxInt64, func() (uint64, error) { return 0, errors.New("no cgroup") }, noWalk)
	require.Greater(t, system, 2*mb)

	for _, tc := range []struct {
		name          string
		leaf          uint64
		walk          func(uint64) (uint64, error)
		wantPageCache uint64
	}{
		{"parent limit below the leaf", 2 * mb, func(uint64) (uint64, error) { return mb, nil }, mb},
		{"walk drops the leaf", mb, func(uint64) (uint64, error) { return 2 * mb, nil }, 2 * mb},
		{"failed walk drops the leaf: with a subtree mount it is the limit of another group", mb, noWalk, system},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var walkLeaf uint64
			total, pageCache := probeMemoryWith(t, math.MaxInt64, func() (uint64, error) { return tc.leaf, nil },
				func(leaf uint64) (uint64, error) { walkLeaf = leaf; return tc.walk(leaf) })
			require.Equal(t, tc.leaf, total, "parent cgroup limits do not narrow TotalMemory")
			require.Equal(t, tc.wantPageCache, pageCache)
			require.Equal(t, tc.leaf, walkLeaf)
		})
	}
}
