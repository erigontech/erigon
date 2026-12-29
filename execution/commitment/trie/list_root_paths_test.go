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

package trie

import (
	"bytes"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/rlp"
)

// DeriveListRoot must match the generic trie across chunk edges (leaf count and byte bound),
// with inline (<32 bytes) and hashed leaves mixed in one chunk.
func TestDeriveListRootMatchesTrie(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	lengths := []int{1, 2, 20, 31, 32, 55, 56, 300, 70_000, 800_000} // the trie hasher buffer holds 1 MB
	for _, size := range []int{1, 2, 63, 64, 65, 127, 128, 129, 130, 191, 192, 193, 255, 256, 257, 1000, 4097} {
		values := make([][]byte, size)
		for i := range values {
			n := lengths[rng.IntN(len(lengths)-1)]
			if size <= 130 && rng.IntN(16) == 0 {
				n = lengths[len(lengths)-1]
			}
			values[i] = make([]byte, n)
			for j := range values[i] {
				values[i][j] = byte(rng.Uint32())
			}
		}
		tr := NewTestRLPTrie(common.Hash{})
		var key [maxListIndexBytes]byte
		for i, v := range values {
			tr.Update(key[:rlp.EncodeU64ToBuf(uint64(i), key[:])], v)
		}
		encode := func(i int, w *bytes.Buffer) { w.Write(values[i]) }
		require.Equal(t, tr.Hash(), DeriveListRoot(size, encode), "size %d", size)
	}
}

// Large items must not make DeriveListRoot allocate several times their size: a chunk buffer
// that doubles up to the chunk byte bound did.
func TestDeriveListRootLargeItemsAllocation(t *testing.T) {
	const n, itemLen = 7, 300_000
	values := make([][]byte, n)
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte(i + 1)}, itemLen)
	}
	encode := func(i int, w *bytes.Buffer) { w.Write(values[i]) }
	// Two collections empty the buffer pool, so the call allocates every buffer it needs.
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	DeriveListRoot(n, encode)
	runtime.ReadMemStats(&after)
	// Under the race detector bytes.Buffer allocates twice per growth: twice the items plus rounding.
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(2*n*itemLen+n*listOwnLeafBytes))
}

func TestDeriveListRootConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			tr := NewTestRLPTrie(common.Hash{})
			values := make([][]byte, 20)
			var key [maxListIndexBytes]byte
			for i := range values {
				values[i] = bytes.Repeat([]byte{byte(g + 1)}, 1+i*(g+1)*500)
				tr.Update(key[:rlp.EncodeU64ToBuf(uint64(i), key[:])], values[i])
			}
			want := tr.Hash()
			for range 50 {
				assert.Equal(t, want, DeriveListRoot(len(values), func(i int, w *bytes.Buffer) { w.Write(values[i]) }))
			}
		})
	}
	wg.Wait()
}

func TestFitsListPool(t *testing.T) {
	bufs := func(caps ...int) []*bytes.Buffer {
		out := make([]*bytes.Buffer, len(caps))
		for i, c := range caps {
			out[i] = bytes.NewBuffer(make([]byte, 0, c))
		}
		return out
	}
	half := maxPooledListBytes / 2
	require.True(t, fitsListPool(bufs(maxPooledListBytes)))
	require.True(t, fitsListPool(bufs(half, half)))
	require.False(t, fitsListPool(bufs(half, half+1)))
	require.False(t, fitsListPool(bufs(maxPooledListBytes+1)))
}

func TestSumManyParallelMatchesSumMany256(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5))
	for n := 1; n <= 40; n++ {
		msgs := make([][]byte, n)
		for i := range msgs {
			msgs[i] = make([]byte, rng.IntN(3000))
			for j := range msgs[i] {
				msgs[i][j] = byte(rng.Uint32())
			}
		}
		want, got := make([][32]byte, n), make([][32]byte, n)
		keccak.SumMany256(msgs, want)
		sumManyParallel(msgs, got)
		require.Equal(t, want, got, "n %d", n)
	}
}

func TestStateRootMatchesTrie(t *testing.T) {
	var stream StateRoot
	for _, size := range []int{0, 1, 2, 17, 257, 4097} {
		tr := NewTestRLPTrie(common.Hash{})
		for i := range size {
			var key common.Hash
			key[0], key[30], key[31] = byte(i>>10), byte(i>>8), byte(i)
			val := bytes.Repeat([]byte{byte(i)}, 1+i%128)
			tr.Update(key[:], val)
			require.NoError(t, stream.Add(key[:], val))
		}
		require.Equal(t, tr.Hash(), stream.Root(), "size %d", size)
	}
	key := make([]byte, 32)
	require.Error(t, stream.Add(key[:31], []byte{1}))
	require.NoError(t, stream.Add(key, []byte{1}))
	require.Error(t, stream.Add(key, []byte{1}))
}
