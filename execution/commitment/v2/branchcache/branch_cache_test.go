// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package branchcache

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/elastic/go-freelru"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/cachebudget"
	"github.com/erigontech/erigon/common/maphash"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
)

func TestBranchCache_AccountTrunkRouting(t *testing.T) {
	c := NewBranchCache(10)

	trunkKey := []byte{0xa0, 0xb0}
	c.Put(trunkKey, []byte("trunk-data"), 0, 100)

	got, _, ok := c.Get(trunkKey)
	require.True(t, ok)
	require.Equal(t, []byte("trunk-data"), got)
	require.Equal(t, uint64(1), c.trunkHits.Load())
	require.Equal(t, uint64(0), c.tailHits.Load(), "depth-2 account branch must not land in the tail")

	for i := range 100 {
		c.Put([]byte{0x10, byte(i), byte(i)}, []byte{byte(i)}, 0, 100)
	}
	got, _, ok = c.Get(trunkKey)
	require.True(t, ok, "resident trunk entry must survive tail eviction pressure")
	require.Equal(t, []byte("trunk-data"), got)

	c.Unwind(60)
	_, _, ok = c.Get(trunkKey)
	require.False(t, ok, "trunk entry with txN=100 must drop at unwind floor 60")
}

func TestBranchCache_PinnedCountSurvivesConcurrentInvalidate(t *testing.T) {
	newPrefix := func(contract byte, storageNibbles int) []byte {
		p := make([]byte, 33+(storageNibbles+1)/2)
		if storageNibbles%2 == 1 {
			p[0] = 0x10
		}
		p[1] = contract
		for i := 2; i < len(p); i++ {
			p[i] = byte(i * 3)
		}
		return p
	}

	for _, storageNibbles := range []int{0, 6} {
		t.Run(fmt.Sprintf("depth%d", storageNibbles), func(t *testing.T) {
			prefix := newPrefix(1, storageNibbles)

			for range 20000 {
				c := NewBranchCache(100)
				c.PinEntry(prefix, []byte("v0"), 0, 100)

				var wg sync.WaitGroup
				wg.Go(func() { c.PinEntry(prefix, []byte("v1"), 0, 100) })
				wg.Go(func() { c.Invalidate(prefix) })
				wg.Wait()

				_, _, resident := c.Get(prefix)
				want := 0
				if resident {
					want = 1
				}
				require.Equalf(t, want, c.PinnedCount(),
					"PinnedCount must match residency (resident=%v)", resident)
				c.Close()
			}
		})
	}
}

func TestBranchCache_StorageTrunkPin(t *testing.T) {
	c := NewBranchCache(100)

	prefix := make([]byte, 33)
	for i := 1; i < 33; i++ {
		prefix[i] = byte(i)
	}
	c.PinEntry(prefix, []byte("storage-root"), 0, 100)
	require.Equal(t, 1, c.PinnedCount())

	got, _, ok := c.Get(prefix)
	require.True(t, ok)
	require.Equal(t, []byte("storage-root"), got)
	require.Equal(t, uint64(1), c.pinnedHits.Load())

	c.Unwind(60)
	_, _, ok = c.Get(prefix)
	require.False(t, ok, "pinned storage-trunk entry with txN=100 must drop at unwind floor 60")
}

func TestBranchCache_RootPinning(t *testing.T) {
	c := NewBranchCache(100)

	rootKey := []byte{0x00}
	deepKey := []byte{0x12, 0x34, 0x56}
	c.Put(rootKey, []byte("root-data"), 0, 0)
	c.Put(deepKey, []byte("deep-data"), 0, 0)

	got, _, ok := c.Get(rootKey)
	require.True(t, ok)
	require.Equal(t, []byte("root-data"), got)
	require.Equal(t, uint64(1), c.rootHits.Load())
	require.Equal(t, uint64(0), c.tailHits.Load())

	got, _, ok = c.Get(deepKey)
	require.True(t, ok)
	require.Equal(t, []byte("deep-data"), got)
	require.Equal(t, uint64(1), c.rootHits.Load())
	require.Equal(t, uint64(1), c.tailHits.Load())
}

func TestBranchCache_RootSurvivesEvictionPressure(t *testing.T) {
	c := NewBranchCache(10)
	rootKey := []byte{0x00}
	c.Put(rootKey, []byte("ROOT-PERSISTS"), 0, 0)

	for i := range 100 {
		c.Put([]byte{byte(i), byte(i)}, []byte{byte(i)}, 0, 0)
	}

	got, _, ok := c.Get(rootKey)
	require.True(t, ok, "root should never be evicted from pinned slot")
	require.Equal(t, []byte("ROOT-PERSISTS"), got)

	require.LessOrEqual(t, c.tailLen(), 10, "tail should respect LRU capacity")
}

func TestBranchCache_Invalidate(t *testing.T) {
	c := NewBranchCache(100)
	rootKey := []byte{0x00}
	deepKey := []byte{0x12, 0x34}
	c.Put(rootKey, []byte("r"), 0, 0)
	c.Put(deepKey, []byte("d"), 0, 0)

	c.Invalidate(rootKey)
	_, _, ok := c.Get(rootKey)
	require.False(t, ok, "root invalidated")

	c.Invalidate(deepKey)
	_, _, ok = c.Get(deepKey)
	require.False(t, ok, "deep invalidated")
}

func TestBranchCache_Clear(t *testing.T) {
	c := NewBranchCache(100)
	deepKey := []byte{0x12, 0x34, 0x56}
	c.Put([]byte{0x00}, []byte("r"), 0, 0)
	c.Put(deepKey, []byte("d"), 0, 0)
	_, _, _ = c.Get([]byte{0x00})
	_, _, _ = c.Get(deepKey)

	require.Equal(t, uint64(1), c.rootHits.Load())
	require.Equal(t, uint64(1), c.tailHits.Load())

	c.Clear()
	require.Equal(t, uint64(0), c.rootHits.Load())
	require.Equal(t, uint64(0), c.tailHits.Load())
	_, _, ok := c.Get([]byte{0x00})
	require.False(t, ok)
	_, _, ok = c.Get(deepKey)
	require.False(t, ok)
}

func TestBranchCache_ClearRacingPut_EpochAlias(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()
	c.Unwind(300)

	key := []byte{0x00}
	preClearEpoch := c.coh.Epoch()
	c.Clear()
	c.store(key, &branchCacheEntry{data: []byte("dead-fork-branch"), txN: 200, epoch: preClearEpoch})
	c.Unwind(150)

	_, _, ok := c.Get(key)
	require.False(t, ok, "pre-Clear epoch must not alias the live epoch after a later unwind")
}

func clearDuringBlockedBranchCacheWrite(c *BranchCache, block *sync.Mutex, write func()) {
	// GOMAXPROCS=1 makes each Gosched yield deterministically to the queued goroutine.
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)

	block.Lock()
	writerStarted := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		close(writerStarted)
		write()
		close(writerDone)
	}()
	<-writerStarted
	runtime.Gosched()

	clearDone := make(chan struct{})
	go func() {
		c.Clear()
		close(clearDone)
	}()
	runtime.Gosched()

	block.Unlock()
	<-writerDone
	<-clearDone
}

func TestBranchCache_ClearFencesStartedPut(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()
	c.Unwind(300)

	key := []byte{0x12, 0x34, 0x56}
	clearDuringBlockedBranchCacheWrite(c, &c.tailMu, func() {
		c.Put(key, []byte("dead-fork-branch"), 0, 200)
	})

	_, _, ok := c.Get(key)
	require.False(t, ok, "Clear must remove a Put that started in the retiring generation")
}

func TestBranchCache_ClearFencesStartedPinEntry(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()
	c.Unwind(300)

	key := make([]byte, 33)
	key[32] = 1
	clearDuringBlockedBranchCacheWrite(c, &c.pinnedMu, func() {
		c.PinEntry(key, []byte("dead-fork-branch"), 0, 200)
	})

	_, _, ok := c.Get(key)
	require.False(t, ok, "Clear must remove a PinEntry that started in the retiring generation")
}

func TestBranchCache_Stats(t *testing.T) {
	c := NewBranchCache(100)
	tailHit := []byte{0x12, 0x34, 0x56}
	tailMiss := []byte{0x12, 0x34, 0x57}
	c.Put([]byte{0x00}, []byte("rrr"), 0, 0)
	c.Put(tailHit, []byte("ddd"), 0, 0)
	_, _, _ = c.Get([]byte{0x00})
	_, _, _ = c.Get(tailHit)
	_, _, _ = c.Get(tailMiss)

	s := c.Stats()
	for _, want := range []string{
		"root hit=1 miss=0",
		"tail hit=1 miss=1 (50.0%) entries=1",
	} {
		require.Contains(t, s, want, "Stats output: %s", s)
	}
	require.Contains(t, s, "trunk hit=", "Stats output: %s", s)
	require.Contains(t, s, "pin hit=", "Stats output: %s", s)
	require.True(t, strings.HasPrefix(s, "branch-cache "))
}

const twoTailKeyCapacity = 2 * branchCacheTailShards

func TestBranchCache_Unwind_DropsStaleAboveFloorLazily(t *testing.T) {
	c := NewBranchCache(twoTailKeyCapacity)

	rootKey := []byte{0x00}
	tailKeyKeep := []byte{0x1a, 0xb0, 0x00}
	tailKeyDrop := []byte{0x1a, 0xb0, 0x01}

	c.Put(rootKey, []byte("root-keep"), 0, 50)
	c.Put(tailKeyKeep, []byte("tail-keep"), 0, 50)
	c.Put(tailKeyDrop, []byte("tail-drop"), 0, 100)

	c.Unwind(60)

	_, _, ok := c.Get(rootKey)
	require.True(t, ok, "root entry with txN=50 must survive floor=60")
	_, _, ok = c.Get(tailKeyKeep)
	require.True(t, ok, "tail entry with txN=50 must survive floor=60")
	_, _, ok = c.Get(tailKeyDrop)
	require.False(t, ok, "tail entry with txN=100 must drop at floor=60")
	require.Equal(t, uint64(2), c.tailHits.Load(), "both keys must exercise the LRU tail")
}

func TestBranchCache_Unwind_AcrossAllTiers(t *testing.T) {
	c := NewBranchCache(100)

	rootKey := []byte{0x00}
	trunkKey := []byte{0xa0, 0xb0}
	tailKey := []byte{0x1a, 0xb0, 0x00}

	c.Put(rootKey, []byte("root"), 0, 100)
	c.Put(trunkKey, []byte("trunk"), 0, 100)
	c.Put(tailKey, []byte("tail"), 0, 100)

	c.Unwind(50)

	_, _, ok := c.Get(rootKey)
	require.False(t, ok, "root entry at txN>=floor must drop")
	_, _, ok = c.Get(trunkKey)
	require.False(t, ok, "trunk entry at txN>=floor must drop")
	_, _, ok = c.Get(tailKey)
	require.False(t, ok, "tail entry at txN>=floor must drop")
	require.Equal(t, uint64(1), c.trunkHits.Load(), "trunk key must route to the account trunk")
	require.Equal(t, uint64(1), c.tailHits.Load(), "tail key must route to the LRU tail")
}

func TestBranchCache_Unwind_FloorBoundary(t *testing.T) {
	c := NewBranchCache(twoTailKeyCapacity)

	belowKey := []byte{0x1a, 0xb0, 0x00}
	atKey := []byte{0x1a, 0xb0, 0x01}
	c.Put(belowKey, []byte("below"), 0, 99)
	c.Put(atKey, []byte("at"), 0, 100)

	c.Unwind(100)

	_, _, ok := c.Get(belowKey)
	require.True(t, ok, "entry at txN=floor-1 must survive")
	_, _, ok = c.Get(atKey)
	require.False(t, ok, "entry at txN==floor must drop (rolled-back block)")
	require.Equal(t, uint64(2), c.tailHits.Load(), "both keys must exercise the LRU tail")
}

func TestBranchCache_Unwind_CurrentEpochSurvives(t *testing.T) {
	c := NewBranchCache(100)

	key := []byte{0xa0, 0xb0}
	c.Put(key, []byte("old-fork"), 0, 100)
	c.Unwind(50)
	c.Put(key, []byte("new-fork"), 0, 100)

	v, _, ok := c.Get(key)
	require.True(t, ok, "current-epoch entry must survive even with txN>=floor")
	require.Equal(t, "new-fork", string(v), "must serve the re-executed value, not the dead-fork one")
}

func TestBranchCache_Unwind_FrozenSurvives(t *testing.T) {
	c := NewBranchCache(100)
	key := []byte{0xa0, 0xb0}
	c.Put(key, []byte("frozen"), 0, 0)
	c.Unwind(50)
	_, _, ok := c.Get(key)
	require.True(t, ok, "frozen txN=0 entry must survive any positive-txN unwind")
}

func TestBranchCache_StateKeyNeverCached(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()

	c.Put(commitment.KeyCommitmentState, []byte("checkpoint"), 1, 1)
	_, _, ok := c.Get(commitment.KeyCommitmentState)
	require.False(t, ok, "state key must never be served from the cache")
	require.Equal(t, 0, c.tailLen(), "state key must not occupy a tail slot")

	deepKey := []byte{0x12, 0x34}
	c.Put(deepKey, []byte("d"), 0, 0)
	c.Invalidate(commitment.KeyCommitmentState)
	got, _, ok := c.Get(deepKey)
	require.True(t, ok, "invalidating the state key must not evict real entries")
	require.Equal(t, []byte("d"), got)
}

func TestBranchCache_ShardedTailUnwindAcrossShards(t *testing.T) {
	c := NewBranchCache(DefaultBranchCacheTailCapacity)
	defer c.Close()

	const n = 64
	const watermark = 32
	for i := range n {
		prefix := []byte{0x01, byte(i), byte(i >> 8)}
		c.Put(prefix, []byte{byte(i)}, 0, uint64(i))
	}

	c.Unwind(watermark)

	for i := range n {
		prefix := []byte{0x01, byte(i), byte(i >> 8)}
		_, _, ok := c.Get(prefix)
		if uint64(i) >= watermark {
			require.False(t, ok, "entry txN=%d must be dropped by floor=%d", i, watermark)
		} else {
			require.True(t, ok, "entry txN=%d must survive floor=%d", i, watermark)
		}
	}
}

func TestBranchCache_ConcurrentTailGrow(t *testing.T) {
	c := NewBranchCache(4096)
	defer c.Close()

	const (
		workers   = 8
		perWorker = 2000
	)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range perWorker {
				key := []byte{0x10, byte(w), byte(i), byte(i >> 8)}
				c.Put(key, []byte{byte(i)}, 0, 100)
				c.Get(key)
			}
		})
	}
	wg.Wait()
}

func storageNibblesReference(prefix []byte) (nib [4]byte, n int) {
	full := nibbles.CompactToHex(prefix)
	n = len(full) - 64
	for i := 0; i < n && i < 4; i++ {
		nib[i] = full[64+i]
	}
	return nib, n
}

func TestStorageNibbles_MatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for range 5000 {
		l := 33 + rng.Intn(20)
		prefix := make([]byte, l)
		rng.Read(prefix)
		oddBit := byte(0)
		if rng.Intn(2) == 1 {
			oddBit = 0x10
		}
		prefix[0] = prefix[0]&0x0f | oddBit

		wantNib, wantN := storageNibblesReference(prefix)
		var gotNib [4]byte
		gotN := storageNibbles(prefix, &gotNib)
		require.Equalf(t, wantN, gotN, "n mismatch len=%d prefix0=%#x", l, prefix[0])
		if gotN <= 4 {
			require.Equalf(t, wantNib, gotNib, "nibbles mismatch len=%d prefix0=%#x", l, prefix[0])
		}
	}
}

func TestBranchCache_StorageRouteRejectsTerminator(t *testing.T) {
	prefix := make([]byte, 34)
	for i := 1; i < len(prefix); i++ {
		prefix[i] = byte(i)
	}
	for _, flag := range []byte{0x20, 0x30} {
		prefix[0] = flag
		c := NewBranchCache(100)
		var nibBuf [4]byte
		_, _, routed := c.storageRoute(prefix, true, &nibBuf)
		require.Falsef(t, routed, "terminator-flagged prefix (%#x) must fall through to the tail", flag)

		c.PinEntry(prefix, []byte("v"), 0, 100)
		got, _, ok := c.Get(prefix)
		require.Truef(t, ok, "terminator-flagged prefix (%#x) must still round-trip", flag)
		require.Equal(t, []byte("v"), got)
		c.Close()
	}
}

func TestBranchCache_StorageRoute_ZeroAlloc(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()

	even := make([]byte, 33)
	for i := 1; i < 33; i++ {
		even[i] = byte(i)
	}
	c.PinEntry(even, []byte("even"), 0, 100)

	odd := make([]byte, 34)
	odd[0] = 0x10
	for i := 1; i < 34; i++ {
		odd[i] = byte(i * 7)
	}
	c.PinEntry(odd, []byte("odd"), 0, 100)

	for _, prefix := range [][]byte{even, odd} {
		allocs := testing.AllocsPerRun(1000, func() {
			var nibBuf [4]byte
			_, _, _ = c.storageRoute(prefix, false, &nibBuf)
		})
		require.Zerof(t, allocs, "storageRoute must not allocate on a storage-tier lookup, prefix0=%#x", prefix[0])

		allocs = testing.AllocsPerRun(1000, func() {
			var nibBuf [4]byte
			_, _, _ = c.storageRoute(prefix, true, &nibBuf)
		})
		require.Zerof(t, allocs, "storageRoute must not allocate routing to a resident contract, prefix0=%#x", prefix[0])
	}
}

func TestBranchCache_StorageTrunkRoundTripAcrossDepths(t *testing.T) {
	for depth := range 9 {
		total := 64 + depth
		oddFlag := total%2 == 1
		prefix := make([]byte, total/2+1)
		if oddFlag {
			prefix[0] = 0x10
		}
		for i := 1; i < len(prefix); i++ {
			prefix[i] = byte(i*11 + depth)
		}

		t.Run(fmt.Sprintf("depth%d", depth), func(t *testing.T) {
			c := NewBranchCache(100)
			defer c.Close()
			want := fmt.Sprintf("d%d", depth)
			c.PinEntry(prefix, []byte(want), 0, 100)

			got, _, ok := c.Get(prefix)
			require.Truef(t, ok, "pinned entry must read back, depth=%d", depth)
			require.Equal(t, want, string(got))
			require.Equalf(t, 1, c.PinnedCount(), "depth=%d", depth)

			c.Invalidate(prefix)
			_, _, ok = c.Get(prefix)
			require.Falsef(t, ok, "invalidated entry must be gone, depth=%d", depth)
			require.Zerof(t, c.PinnedCount(), "depth=%d", depth)
		})
	}
}

func TestBranchCache_UnpinContractDropsTheTrunk(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()

	var hash [32]byte
	for i := range hash {
		hash[i] = byte(i + 1)
	}
	prefixAt := func(storageNibbles int) []byte {
		total := 64 + storageNibbles
		p := make([]byte, total/2+1)
		copy(p[1:], hash[:])
		for i := 33; i < len(p); i++ {
			p[i] = byte(i * 7)
		}
		return p
	}

	depths := []int{0, int(c.maxDepth), int(c.maxDepth) + 2}
	prefixes := make([][]byte, 0, len(depths))
	for _, d := range depths {
		p := prefixAt(d)
		got, ok := ContractHashFromPrefix(p)
		require.Truef(t, ok, "depth %d must route as storage", d)
		require.Equalf(t, hash, got, "depth %d must carry the contract hash", d)
		var nibBuf [4]byte
		require.Equalf(t, d, storageNibbles(p, &nibBuf), "depth %d prefix must have %d storage nibbles", d, d)
		c.PinEntry(p, []byte(fmt.Sprintf("v%d", d)), 0, 100)
		prefixes = append(prefixes, p)
	}
	require.Equal(t, len(depths), c.PinnedCount())

	other := prefixAt(0)
	other[1] ^= 0xff
	c.PinEntry(other, []byte("other"), 0, 100)
	require.Equal(t, len(depths)+1, c.PinnedCount())

	c.UnpinContract(hash[:])

	require.Equal(t, 1, c.PinnedCount(), "only the other contract's pin must survive")
	for i, p := range prefixes {
		_, _, ok := c.Get(p)
		require.Falsef(t, ok, "depth %d must be gone after UnpinContract", depths[i])
	}
	_, _, ok := c.Get(other)
	require.True(t, ok, "a different contract's trunk must be untouched")

	var nibBuf [4]byte
	_, _, routed := c.storageRoute(prefixes[0], false, &nibBuf)
	require.False(t, routed, "a demoted contract must stop routing to a dead trunk")

	c.PinEntry(prefixes[0], []byte("repin"), 0, 100)
	require.Equal(t, 2, c.PinnedCount(), "re-promotion must rebuild the trunk and count once")
	got, _, ok := c.Get(prefixes[0])
	require.True(t, ok)
	require.Equal(t, "repin", string(got))
}

func TestBranchCache_UnpinContractDoesNotResurrectTheTail(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()

	var hash [32]byte
	for i := range hash {
		hash[i] = byte(i + 1)
	}
	prefix := make([]byte, 35)
	copy(prefix[1:], hash[:])
	prefix[33], prefix[34] = 0xab, 0xcd

	c.Put(prefix, []byte("v1-before-promotion"), 0, 100)
	_, _, ok := c.Get(prefix)
	require.True(t, ok, "the pre-promotion write lands in the tail")

	c.PinEntry(prefix, []byte("v2-pinned"), 0, 200)
	c.Put(prefix, []byte("v3-while-pinned"), 0, 300)
	got, _, ok := c.Get(prefix)
	require.True(t, ok)
	require.Equal(t, "v3-while-pinned", string(got), "a pinned prefix reads from the trunk")

	c.UnpinContract(hash[:])

	got, _, ok = c.Get(prefix)
	require.Falsef(t, ok, "demote must miss, not republish the shadowed tail copy (got %q)", got)
	require.Zero(t, c.PinnedCount())
}

func TestBranchCache_GetBeforeDoesNotEvict(t *testing.T) {
	c := NewBranchCache(twoTailKeyCapacity)
	key := []byte{0x1a, 0xb0, 0x00}
	c.Put(key, []byte("canonical"), 3, 100)
	for _, bound := range []uint64{0, 99, 100} {
		_, _, ok := c.GetBefore(key, bound)
		require.False(t, ok)
	}
	got, step, ok := c.GetBefore(key, 101)
	require.True(t, ok)
	require.Equal(t, uint64(3), step)
	require.Equal(t, []byte("canonical"), got)
	got, _, ok = c.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("canonical"), got)
	c.Unwind(100)
	_, _, ok = c.GetBefore(key, 101)
	require.False(t, ok, "a local bound must still honor canonical invalidation")
}

func TestBranchCache_FillDropsViewsOlderThanCommittedUnwind(t *testing.T) {
	c := NewBranchCache(100)
	key := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	c.UnwindCommitted(10, 7)

	c.Fill(key, []byte("old-view"), 1, 6)
	_, _, ok := c.Get(key)
	require.False(t, ok)

	c.Fill(key, []byte("new-view"), 1, 7)
	got, _, ok := c.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("new-view"), got)
}

func TestBranchCache_FillDropsViewsOlderThanCommitted(t *testing.T) {
	c := NewBranchCache(100)
	defer c.Close()
	key := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	c.Committed(7)
	c.Put(key, []byte("committed"), 1, 20)

	c.Fill(key, []byte("old-view"), 1, 6)
	got, _, ok := c.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("committed"), got)

	c.Committed(5)
	c.Fill(key, []byte("old-view"), 1, 6)
	got, _, ok = c.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("committed"), got, "an older commit view must not lower the bound")

	other := []byte{0x01, 0x02, 0x03, 0x04, 0x06}
	c.Fill(other, []byte("commit-view"), 1, 7)
	got, _, ok = c.Get(other)
	require.True(t, ok, "a view opened at the commit must still fill")
	require.Equal(t, []byte("commit-view"), got)
}

// startFillers runs four goroutines that fill key with value until stop is called.
func startFillers(c *BranchCache, key, value []byte) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					c.Fill(key, value, 1, 1)
					runtime.Gosched() // with few CPUs, busy fillers starve the goroutine under test
				}
			}
		})
	}
	return func() { close(done); wg.Wait() }
}

func TestBranchCache_FillRacingCommittedDeletion(t *testing.T) {
	key := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	for range 2000 {
		c := NewBranchCache(100)
		stop := startFillers(c, key, []byte("replaced"))
		runtime.Gosched()
		c.Committed(2)
		c.Invalidate(key)
		stop()
		got, _, ok := c.Get(key)
		c.Close()
		require.False(t, ok, "served %q after the deletion committed", got)
	}
}

func TestBranchCache_FillRacingUnwindCommitted(t *testing.T) {
	key := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	for range 2000 {
		func() {
			c := NewBranchCache(100)
			defer c.Close()
			stop := startFillers(c, key, []byte("dead"))
			defer stop()
			runtime.Gosched()
			c.UnwindCommitted(10, 2)
			for range 100 {
				got, _, ok := c.Get(key)
				require.False(t, ok, "served %q after the unwind committed", got)
			}
		}()
	}
}

func TestBranchCache_ReadFillHasNoKnownWriteTime(t *testing.T) {
	c := NewBranchCache(16)
	t.Cleanup(c.Close)
	filled, written := []byte{1}, []byte{2}
	c.Fill(filled, []byte("observed"), 0, 1)
	c.Put(written, []byte("written"), 0, 2)
	got, _, ok := c.Get(filled)
	require.True(t, ok)
	require.Equal(t, []byte("observed"), got)
	for _, bound := range []uint64{0, 18, math.MaxUint64 - 1} {
		_, _, ok = c.GetBefore(filled, bound)
		require.False(t, ok, "a read fill has no known write time for bound %d", bound)
	}
	got, _, ok = c.Get(filled)
	require.True(t, ok, "a bounded miss must leave the fill available to unbounded reads")
	require.Equal(t, []byte("observed"), got)
	c.Unwind(18)
	_, _, ok = c.Get(filled)
	require.False(t, ok)
	got, _, ok = c.Get(written)
	require.True(t, ok)
	require.Equal(t, []byte("written"), got)
}

func withTailGrowBudget(t *testing.T) {
	t.Helper()
	prev := cachebudget.Global
	cachebudget.Global = cachebudget.New(16 * tailStartCapacity * tailEntryBytes)
	t.Cleanup(func() { cachebudget.Global = prev })
}

func TestBranchCacheTailGrowKeepsCommittedChanges(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	withTailGrowBudget(t)
	c := NewBranchCache(2 * tailStartCapacity)
	t.Cleanup(c.Close)
	tail := c.tailForWrite()
	var copying atomic.Bool
	var last uint64
	paused, resume := make(chan struct{}), make(chan struct{})
	old, err := freelru.NewShardedWithSize[uint64, *branchCacheEntry](1, tailStartCapacity, tailStartCapacity, func(k uint64) uint32 {
		if copying.Load() && k == last {
			close(paused)
			<-resume
		}
		return u64ident(k)
	})
	require.NoError(t, err)
	tail.cur.Store(old)
	prefixes := make(map[uint64][]byte)
	for i := range tailStartCapacity {
		key := binary.BigEndian.AppendUint32([]byte{0}, uint32(i))
		prefixes[maphash.Hash(key)] = key
		c.Fill(key, []byte("before"), 1, 1)
	}
	order := old.Keys()
	deleted, updated := prefixes[order[0]], prefixes[order[1]]
	last = order[len(order)-1]
	copying.Store(true)
	var tasks sync.WaitGroup
	growDone := make(chan struct{})
	tasks.Go(func() {
		defer close(growDone)
		tail.maybeGrow()
	})
	select {
	case <-paused:
	case <-growDone:
		t.Fatal("tail growth finished before reaching the pause point")
	}
	started := make(chan struct{})
	tasks.Go(func() {
		c.Committed(2)
		close(started)
		c.Invalidate(deleted)
		c.Put(updated, []byte("after"), 2, 2)
	})
	<-started
	runtime.Gosched()
	close(resume)
	tasks.Wait()
	require.Equal(t, uint32(2*tailStartCapacity), tail.curCap.Load())
	_, _, found := c.Get(deleted)
	assert.False(t, found, "resize restored a committed deletion")
	got, _, _ := c.Get(updated)
	assert.Equal(t, []byte("after"), got)
}

func runDuringTailGrow(t *testing.T, seed func(c *BranchCache) [][]byte, op func(c *BranchCache)) *BranchCache {
	t.Helper()
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	withTailGrowBudget(t)

	c := NewBranchCache(2 * tailStartCapacity)
	t.Cleanup(c.Close)

	tail := c.tailForWrite()
	var copying atomic.Bool
	var last uint64
	var pauseOnce sync.Once
	paused, resume := make(chan struct{}), make(chan struct{})
	old, err := freelru.NewShardedWithSize[uint64, *branchCacheEntry](1, tailStartCapacity, tailStartCapacity, func(k uint64) uint32 {
		if copying.Load() && k == last {
			pauseOnce.Do(func() { close(paused) })
			<-resume
		}
		return u64ident(k)
	})
	require.NoError(t, err)
	tail.cur.Store(old)

	half := tailStartCapacity / 2
	for i := range half {
		key := binary.BigEndian.AppendUint32([]byte{0x00}, uint32(i))
		c.Put(key, []byte("filler"), 1, 1)
	}
	targets := seed(c)
	for i := half; c.tailLen() < tailStartCapacity; i++ {
		key := binary.BigEndian.AppendUint32([]byte{0x00}, uint32(i))
		c.Put(key, []byte("filler"), 1, 1)
	}

	order := old.Keys()
	require.Equal(t, tailStartCapacity, len(order))
	pos := make(map[uint64]int, len(order))
	for i, k := range order {
		pos[k] = i
	}
	lastIdx := len(order) - 2
	last = order[lastIdx]
	usedStripes := make(map[*sync.Mutex]bool, len(targets))
	for _, target := range targets {
		idx, ok := pos[maphash.Hash(target)]
		require.True(t, ok, "seeded key must reside in tail")
		require.Greater(t, idx, 0)
		require.Less(t, idx, lastIdx)
		usedStripes[c.putStripe(target)] = true
	}

	trigger := []byte{0x05, 0xff, 0xff, 0xff, 0x00}
	for usedStripes[c.putStripe(trigger)] {
		trigger[4]++
	}

	copying.Store(true)
	var tasks sync.WaitGroup
	growDone := make(chan struct{})
	tasks.Go(func() {
		defer close(growDone)
		c.Put(trigger, []byte("trigger"), 1, 1)
	})
	select {
	case <-paused:
	case <-growDone:
		t.Fatal("tail growth finished before reaching the pause point")
	}

	started := make(chan struct{})
	tasks.Go(func() {
		close(started)
		op(c)
	})
	<-started
	for range 16 {
		runtime.Gosched()
	}
	close(resume)
	tasks.Wait()
	require.Equal(t, uint32(2*tailStartCapacity), tail.curCap.Load())
	return c
}

func runAddDuringTailGrow(t *testing.T, target []byte, seed func(c *BranchCache), replace func(c *BranchCache)) *BranchCache {
	t.Helper()
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	withTailGrowBudget(t)

	c := NewBranchCache(2 * tailStartCapacity)
	t.Cleanup(c.Close)

	tail := c.tailForWrite()
	targetHash := maphash.Hash(target)
	var pauseAdd atomic.Bool
	addEntered, resumeAdd := make(chan struct{}), make(chan struct{})
	old, err := freelru.NewShardedWithSize[uint64, *branchCacheEntry](1, tailStartCapacity, tailStartCapacity, func(k uint64) uint32 {
		if k == targetHash && pauseAdd.CompareAndSwap(true, false) {
			close(addEntered)
			<-resumeAdd
		}
		return u64ident(k)
	})
	require.NoError(t, err)
	tail.cur.Store(old)

	half := tailStartCapacity / 2
	for i := range half {
		key := binary.BigEndian.AppendUint32([]byte{0x00}, uint32(i))
		c.Put(key, []byte("filler"), 1, 1)
	}
	seed(c)
	for i := half; c.tailLen() < tailStartCapacity-1; i++ {
		key := binary.BigEndian.AppendUint32([]byte{0x00}, uint32(i))
		c.Put(key, []byte("filler"), 1, 1)
	}
	require.Equal(t, tailStartCapacity-1, c.tailLen())

	usedStripes := map[*sync.Mutex]bool{c.putStripe(target): true}
	fillerLast := []byte{0x04, 0xff, 0xff, 0xff, 0x00}
	for usedStripes[c.putStripe(fillerLast)] {
		fillerLast[4]++
	}
	usedStripes[c.putStripe(fillerLast)] = true
	trigger := []byte{0x05, 0xff, 0xff, 0xff, 0x00}
	for usedStripes[c.putStripe(trigger)] {
		trigger[4]++
	}

	pauseAdd.Store(true)
	var tasks sync.WaitGroup
	addDone := make(chan struct{})
	tasks.Go(func() {
		defer close(addDone)
		replace(c)
	})
	select {
	case <-addEntered:
	case <-addDone:
		t.Fatal("replacement finished before reaching the old LRU")
	}

	c.Put(fillerLast, []byte("filler"), 1, 1)
	require.Equal(t, tailStartCapacity, old.Len())

	growStarted := make(chan struct{})
	growDone := make(chan struct{})
	tasks.Go(func() {
		defer close(growDone)
		close(growStarted)
		c.Put(trigger, []byte("trigger"), 1, 1)
	})
	<-growStarted
waitGrow:
	for range 32 {
		select {
		case <-growDone:
			break waitGrow
		default:
			runtime.Gosched()
		}
	}
	close(resumeAdd)
	tasks.Wait()
	require.Equal(t, uint32(2*tailStartCapacity), tail.curCap.Load())
	return c
}

func TestBranchCache_TailGrowPublic_AddFence(t *testing.T) {
	t.Run("Put", func(t *testing.T) {
		target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x11}
		c := runAddDuringTailGrow(t, target, func(c *BranchCache) {
			c.Put(target, []byte("before"), 1, 10)
		}, func(c *BranchCache) {
			c.Put(target, []byte("after"), 2, 20)
		})
		got, step, ok := c.Get(target)
		assert.True(t, ok)
		assert.Equal(t, []byte("after"), got)
		assert.Equal(t, uint64(2), step)
		gotBefore25, stepBefore25, okBefore25 := c.GetBefore(target, 25)
		assert.True(t, okBefore25)
		assert.Equal(t, []byte("after"), gotBefore25)
		assert.Equal(t, uint64(2), stepBefore25)
		_, _, okBefore15 := c.GetBefore(target, 15)
		assert.False(t, okBefore15)
	})

	t.Run("Fill", func(t *testing.T) {
		target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x12}
		c := runAddDuringTailGrow(t, target, func(c *BranchCache) {
			c.Fill(target, []byte("before"), 1, 1)
			c.Committed(2)
		}, func(c *BranchCache) {
			c.Fill(target, []byte("after"), 2, 2)
		})
		got, step, ok := c.Get(target)
		assert.True(t, ok)
		assert.Equal(t, []byte("after"), got)
		assert.Equal(t, uint64(2), step)
		_, _, okBefore := c.GetBefore(target, 20)
		assert.False(t, okBefore)
	})

	t.Run("PinEntryNonStorage", func(t *testing.T) {
		target := make([]byte, 34)
		target[0] = 0x20
		for i := 1; i < len(target); i++ {
			target[i] = byte(i + 13)
		}
		c := runAddDuringTailGrow(t, target, func(c *BranchCache) {
			c.Put(target, []byte("before"), 1, 10)
		}, func(c *BranchCache) {
			c.PinEntry(target, []byte("after"), 2, 20)
		})
		got, step, ok := c.Get(target)
		assert.True(t, ok)
		assert.Equal(t, []byte("after"), got)
		assert.Equal(t, uint64(2), step)
		gotBefore25, stepBefore25, okBefore25 := c.GetBefore(target, 25)
		assert.True(t, okBefore25)
		assert.Equal(t, []byte("after"), gotBefore25)
		assert.Equal(t, uint64(2), stepBefore25)
		_, _, okBefore15 := c.GetBefore(target, 15)
		assert.False(t, okBefore15)
	})
}

func TestBranchCache_TailGrowPublic_Invalidate(t *testing.T) {
	target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x01}
	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 10)
		return [][]byte{target}
	}, func(c *BranchCache) {
		c.Invalidate(target)
	})
	_, _, ok := c.Get(target)
	assert.False(t, ok, "Get must miss after Invalidate during tail grow")
	_, _, okBefore := c.GetBefore(target, 20)
	assert.False(t, okBefore, "GetBefore must miss after Invalidate during tail grow")
}

func TestBranchCache_TailGrowPublic_Put(t *testing.T) {
	target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x02}
	other := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x03}
	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 10)
		c.Put(other, []byte("other"), 1, 10)
		return [][]byte{target, other}
	}, func(c *BranchCache) {
		c.Invalidate(other)
		c.Put(target, []byte("after"), 2, 20)
	})
	got, step, ok := c.Get(target)
	assert.True(t, ok)
	assert.Equal(t, []byte("after"), got)
	assert.Equal(t, uint64(2), step)
	gotBefore25, stepBefore25, okBefore25 := c.GetBefore(target, 25)
	assert.True(t, okBefore25)
	assert.Equal(t, []byte("after"), gotBefore25)
	assert.Equal(t, uint64(2), stepBefore25)
	_, _, okBefore15 := c.GetBefore(target, 15)
	assert.False(t, okBefore15)
}

func TestBranchCache_TailGrowPublic_Fill(t *testing.T) {
	target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x04}
	other := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x05}
	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Fill(target, []byte("before"), 1, 1)
		c.Put(other, []byte("other"), 1, 10)
		return [][]byte{target, other}
	}, func(c *BranchCache) {
		c.Invalidate(other)
		c.Committed(2)
		c.Fill(target, []byte("after"), 2, 2)
	})
	got, step, ok := c.Get(target)
	assert.True(t, ok)
	assert.Equal(t, []byte("after"), got)
	assert.Equal(t, uint64(2), step)
	_, _, okBefore := c.GetBefore(target, 20)
	assert.False(t, okBefore)
}

func TestBranchCache_TailGrowPublic_PinEntryStorage(t *testing.T) {
	var contract [32]byte
	for i := range contract {
		contract[i] = byte(i + 1)
	}
	target := make([]byte, 35)
	copy(target[1:], contract[:])
	target[33], target[34] = 0xab, 0xcd

	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 10)
		return [][]byte{target}
	}, func(c *BranchCache) {
		c.PinEntry(target, []byte("pinned"), 2, 20)
	})
	c.UnpinContract(contract[:])
	_, _, ok := c.Get(target)
	assert.False(t, ok, "UnpinContract must not resurrect the tail entry removed by PinEntry during tail grow")
	_, _, okBefore := c.GetBefore(target, 20)
	assert.False(t, okBefore)
}

func TestBranchCache_TailGrowPublic_PinEntryNonStorage(t *testing.T) {
	target := make([]byte, 34)
	target[0] = 0x20
	for i := 1; i < len(target); i++ {
		target[i] = byte(i + 7)
	}
	other := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x06}

	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 10)
		c.Put(other, []byte("other"), 1, 10)
		return [][]byte{target, other}
	}, func(c *BranchCache) {
		c.Invalidate(other)
		c.PinEntry(target, []byte("after"), 2, 20)
	})
	got, step, ok := c.Get(target)
	assert.True(t, ok)
	assert.Equal(t, []byte("after"), got)
	assert.Equal(t, uint64(2), step)
	gotBefore25, stepBefore25, okBefore25 := c.GetBefore(target, 25)
	assert.True(t, okBefore25)
	assert.Equal(t, []byte("after"), gotBefore25)
	assert.Equal(t, uint64(2), stepBefore25)
	_, _, okBefore15 := c.GetBefore(target, 15)
	assert.False(t, okBefore15)
}

func TestBranchCache_TailGrowPublic_Unwind(t *testing.T) {
	target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x07}
	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 100)
		return [][]byte{target}
	}, func(c *BranchCache) {
		c.Unwind(50)
		_, _, _ = c.Get(target)
	})
	_, resident := c.tail.Load().cur.Load().Peek(maphash.Hash(target))
	assert.False(t, resident, "published tail must not retain entry evicted during tail grow")
	_, _, ok := c.Get(target)
	assert.False(t, ok)
	_, _, okBefore := c.GetBefore(target, 200)
	assert.False(t, okBefore)
}

func TestBranchCache_TailGrowPublic_UnwindCommitted(t *testing.T) {
	target := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x08}
	targetFill := []byte{0x01, 0xaa, 0xbb, 0xcc, 0x09}
	c := runDuringTailGrow(t, func(c *BranchCache) [][]byte {
		c.Put(target, []byte("before"), 1, 100)
		c.Fill(targetFill, []byte("fill-before"), 1, 1)
		return [][]byte{target, targetFill}
	}, func(c *BranchCache) {
		c.UnwindCommitted(50, 2)
		_, _, _ = c.Get(target)
		_, _, _ = c.Get(targetFill)
	})
	_, targetResident := c.tail.Load().cur.Load().Peek(maphash.Hash(target))
	assert.False(t, targetResident, "published tail must not retain entry evicted during tail grow")
	_, fillResident := c.tail.Load().cur.Load().Peek(maphash.Hash(targetFill))
	assert.False(t, fillResident, "published tail must not retain read fill evicted during tail grow")
	_, _, ok := c.Get(target)
	assert.False(t, ok)
	_, _, okBefore := c.GetBefore(target, 200)
	assert.False(t, okBefore)
	_, _, okFill := c.Get(targetFill)
	assert.False(t, okFill)
}
