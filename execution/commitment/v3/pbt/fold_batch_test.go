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

package pbt

import (
	"bytes"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/execution/commitment"
)

func countHashes(t *testing.T) *atomic.Int64 {
	t.Helper()
	var calls atomic.Int64
	prev := hashHook
	hashHook = func([]byte) { calls.Add(1) }
	t.Cleanup(func() { hashHook = prev })
	return &calls
}

func TestTrieFoldsDirtyRowsOncePerBatch(t *testing.T) {
	keyA := trieCodeKey(0, 0, 1)
	keyB := trieCodeKey(0, 2, 2)
	keyC := trieCodeKey(0, 8, 3)
	ctx := newTrieTestContext()
	_, err := NewTrie(ctx).Process([]Op{{Key: keyA, Value: testTrieValue(1)}, {Key: keyB, Value: testTrieValue(2)}, {Key: keyC, Value: testTrieValue(3)}})
	require.NoError(t, err)

	folded := make(map[string]int)
	hashCalls := countHashes(t)
	trie := NewTrie(ctx)
	trie.foldHook = func(key []byte) { folded[string(key)]++ }
	_, err = trie.Process([]Op{{Key: keyA, Value: testTrieValue(4)}, {Key: keyB, Value: testTrieValue(5)}})
	require.NoError(t, err)
	require.NotEmpty(t, folded)
	for key, count := range folded {
		require.Equal(t, 1, count, "row %x folded more than once", []byte(key))
	}
	require.Equal(t, int64(5), hashCalls.Load())
}

func TestTrieHashHookSeesParallelRows(t *testing.T) {
	ctx := newTrieTestContext()
	hashCalls := countHashes(t)
	trie := parallelTestTrie(ctx)
	_, err := trie.ProcessParallelContext(t.Context(), []Op{
		{Key: trieCodeKey(0, 0, 1), Value: testTrieValue(1)},
		{Key: trieCodeKey(0x80, 0, 2), Value: testTrieValue(2)},
	}, 2)
	require.NoError(t, err)
	require.Equal(t, int64(5), hashCalls.Load())
}

func TestTrieRowArenaReusesAllChunksAfterReset(t *testing.T) {
	requireArenaReuse(t, func(trie *Trie) int { return len(trie.rowChunks) })
}

func TestTrieCellArenaReusesAllChunksAfterReset(t *testing.T) {
	requireArenaReuse(t, func(trie *Trie) int { return len(trie.cellChunks) })
}

func requireArenaReuse(t *testing.T, chunks func(*Trie) int) {
	t.Helper()
	ops := make([]Op, 1000)
	for i := range ops {
		ops[i] = Op{Key: trieCodeKey(byte(i>>8), byte(i), byte(i)), Value: testTrieValue(byte(i))}
	}
	trie := NewTrie(newTrieTestContext())
	var initial int
	for i := range 10 {
		trie.ResetContext(newTrieTestContext())
		_, err := trie.Process(ops)
		require.NoError(t, err)
		if i == 0 {
			initial = chunks(trie)
		}
		require.Equal(t, initial, chunks(trie))
	}
}

func TestTrieSteadyStateAllocations(t *testing.T) {
	ops := make([]Op, 0, 64)
	for i := range 64 {
		ops = append(ops, Op{Key: trieCodeKey(byte(i*4), byte(i), byte(i+1)), Value: testTrieValue(byte(i))})
	}
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	_, err := trie.Process(ops)
	require.NoError(t, err)
	allocs := testing.AllocsPerRun(10, func() {
		trie.ResetContext(ctx)
		_, err = trie.Process(ops)
		if err != nil {
			t.Fatalf("process: %v", err)
		}
	})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 3 {
		trie.ResetContext(ctx)
		_, err = trie.Process(ops)
		require.NoError(t, err)
	}
	runtime.ReadMemStats(&after)
	t.Logf("steady-state allocations=%.2f per op=%.2f bytes per op=%.2f", allocs, allocs/float64(len(ops)), float64(after.TotalAlloc-before.TotalAlloc)/float64(3*len(ops)))
	limit := 14.0
	if race.Enabled {
		limit = 21.0
	}
	require.Less(t, allocs/float64(len(ops)), limit)
}

func TestTrieParallelSteadyStateAllocations(t *testing.T) {
	ops := make([]Op, 0, 64)
	for i := range 64 {
		ops = append(ops, Op{Key: trieCodeKey(byte(i*4), byte(i), byte(i+1)), Value: testTrieValue(byte(i))})
	}
	ctx := newTrieTestContext()
	trie := parallelTestTrie(ctx)
	_, err := trie.ProcessParallelContext(t.Context(), ops, 2)
	require.NoError(t, err)
	allocs := testing.AllocsPerRun(10, func() {
		trie.ResetContext(ctx)
		_, err = trie.ProcessParallelContext(t.Context(), ops, 2)
		if err != nil {
			t.Fatalf("process: %v", err)
		}
	})
	limit := 32.0
	if race.Enabled {
		limit = 48.0
	}
	require.Less(t, allocs/float64(len(ops)), limit)
}

func TestTrieHashHookCountsBucketAndJoinRows(t *testing.T) {
	ops := whaleOps()
	hashCalls := countHashes(t)
	trie := NewTrie(newTrieTestContext())
	_, err := trie.processParallelContext(t.Context(), ops, 2, 7)
	require.NoError(t, err)
	require.Equal(t, int64(33), hashCalls.Load())
}

func TestTrieDirtyPathFoldUsesCachedInternalHashes(t *testing.T) {
	ops := fullRowFoldOps()
	ctx := &cachedLeafRefsTestContext{trieTestContext: newTrieTestContext(), refs: make(map[string]cachedLeafRef)}
	trie := NewTrie(ctx)
	_, err := trie.Process(ops)
	require.NoError(t, err)
	for key, data := range ctx.records {
		ctx.refs[key] = cachedLeafRef{data: bytes.Clone(data), refs: ComputeLeafRefs([]byte(key), data)}
	}

	hashCalls := countHashes(t)
	var foldedRows atomic.Int64
	var foldedRowsWithRefs atomic.Int64
	previousFoldRefHook := foldRefHook
	foldRefHook = func(hasRefs bool) {
		foldedRows.Add(1)
		if hasRefs {
			foldedRowsWithRefs.Add(1)
		}
	}
	t.Cleanup(func() { foldRefHook = previousFoldRefHook })
	_, err = trie.Process([]Op{{Key: ops[7].Key, Value: testTrieValue(0xf7)}})
	require.NoError(t, err)
	require.LessOrEqual(t, hashCalls.Load(), int64(6))
	require.Equal(t, int64(1), foldedRows.Load())
	require.Equal(t, int64(1), foldedRowsWithRefs.Load())
}

type cachedLeafRefsTestContext struct {
	*trieTestContext
	refs map[string]cachedLeafRef
}

type cachedLeafRef struct {
	data []byte
	refs *commitment.LeafRefs
}

func (c *cachedLeafRefsTestContext) LeafRefs(key, data []byte) *commitment.LeafRefs {
	if refs, ok := c.refs[string(key)]; ok && bytes.Equal(refs.data, data) {
		return refs.refs
	}
	return nil
}

func fullRowFoldOps() []Op {
	ops := make([]Op, 16)
	for slot := range ops {
		ops[slot] = Op{Key: trieCodeKey(byte(slot<<4), 0, byte(slot+1)), Value: testTrieValue(byte(slot + 1))}
	}
	sort.Slice(ops, func(i, j int) bool { return bytes.Compare(ops[i].Key, ops[j].Key) < 0 })
	return ops
}
