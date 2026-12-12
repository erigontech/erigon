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

package solid

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func ascendingIndexSets(n int) map[string][]uint64 {
	rng := rand.New(rand.NewSource(11))
	random := func(keepPerMille int) []uint64 {
		var idx []uint64
		for i := range n {
			if rng.Intn(1000) < keepPerMille {
				idx = append(idx, uint64(i))
			}
		}
		return idx
	}
	whole := make([]uint64, n)
	for i := range whole {
		whole[i] = uint64(i)
	}
	return map[string][]uint64{
		"empty":         nil,
		"single":        {uint64(n / 2)},
		"first":         {0},
		"last":          {uint64(n - 1)},
		"leaf edges":    {3, 4, 7, 8},
		"chunk edges":   {255, 256, 257, 511, 512},
		"whole":         whole,
		"sparse":        random(10),
		"third":         random(333),
		"dense":         random(900),
		"chunk 1 and 3": append(append([]uint64{}, whole[256:260]...), whole[768:772]...),
	}
}

func TestUint64ListSetAscendingMatchesSet(t *testing.T) {
	const n = 3000
	for _, progressive := range []bool{false, true} {
		for name, indices := range ascendingIndexSets(n) {
			for _, fresh := range []bool{false, true} {
				t.Run(fmt.Sprintf("progressive=%t/%s/copy=%t", progressive, name, fresh), func(t *testing.T) {
					values := make([]uint64, len(indices))
					for k, i := range indices {
						values[k] = 1_000_000 + i*13
						if k%5 == 0 {
							values[k] = uint64TestValues(n)[i]
						}
					}
					newList := func() (list, src *uint64ListSSZ) {
						src = newDecodedUint64List(t, uint64TestValues(n), progressive)
						hashUint64List(t, src, progressive)
						if !fresh {
							return src, nil
						}
						list = NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
						list.SetProgressiveHashing(progressive)
						src.CopyTo(list)
						return list, src
					}
					want, wantSrc := newList()
					for k, i := range indices {
						want.Set(int(i), values[k])
					}
					got, gotSrc := newList()
					got.SetAscending(indices, values)

					requireSameUint64List(t, want, got, progressive)
					if fresh {
						requireSameUint64List(t, wantSrc, gotSrc, progressive)
						require.Equal(t, uint64TestValues(n), uint64Values(gotSrc))
					}
				})
			}
		}
	}
}

func TestUint64ListSetAscendingUnchangedValuesDoNotCloneChunks(t *testing.T) {
	const n = 1 << 12
	src := newDecodedUint64List(t, uint64TestValues(n), false)
	_, err := src.HashSSZ()
	require.NoError(t, err)
	dst := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
	src.CopyTo(dst)

	indices := ascendingIndexSets(n)["whole"]
	dst.SetAscending(indices, uint64TestValues(n))

	srcChunks, dstChunks := src.u.list.chunks, dst.u.list.chunks
	require.Len(t, dstChunks, len(srcChunks))
	for i := range srcChunks {
		require.Samef(t, srcChunks[i].Load(), dstChunks[i].Load(), "chunk %d was cloned", i)
	}
}

func TestUint64ListSetAscendingClonesOnlyChangedChunks(t *testing.T) {
	const n = 1 << 12
	src := newDecodedUint64List(t, uint64TestValues(n), false)
	_, err := src.HashSSZ()
	require.NoError(t, err)
	dst := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
	src.CopyTo(dst)

	dst.SetAscending([]uint64{0, 600}, []uint64{1, 2})

	srcChunks, dstChunks := src.u.list.chunks, dst.u.list.chunks
	require.False(t, srcChunks[0].Load() == dstChunks[0].Load(), "chunk 0 was not cloned")
	require.True(t, srcChunks[1].Load() == dstChunks[1].Load(), "chunk 1 was cloned")
	require.False(t, srcChunks[2].Load() == dstChunks[2].Load(), "chunk 2 was not cloned")
}

func uint64Values(list *uint64ListSSZ) []uint64 {
	values := make([]uint64, 0, list.Length())
	list.Range(func(_ int, v uint64, _ int) bool {
		values = append(values, v)
		return true
	})
	return values
}

func requireSameUint64List(t *testing.T, want, got *uint64ListSSZ, progressive bool) {
	t.Helper()
	require.Equal(t, uint64Values(want), uint64Values(got))
	wantSSZ, err := want.EncodeSSZ(nil)
	require.NoError(t, err)
	gotSSZ, err := got.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, gotSSZ)
	require.Equal(t, hashUint64List(t, want, progressive), hashUint64List(t, got, progressive))
}

func hashUint64List(t *testing.T, list *uint64ListSSZ, progressive bool) [32]byte {
	t.Helper()
	var root [32]byte
	var err error
	if progressive {
		root, err = list.HashSSZProgressive()
	} else {
		root, err = list.HashSSZ()
	}
	require.NoError(t, err)
	return root
}
