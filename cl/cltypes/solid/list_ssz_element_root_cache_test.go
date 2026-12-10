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
	"encoding/binary"
	"encoding/json"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/clonable"
)

var countedHashes atomic.Int64

type countedElem struct{ V uint64 }

func (e *countedElem) EncodeSSZ(buf []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint64(buf, e.V), nil
}

func (e *countedElem) DecodeSSZ(buf []byte, _ int) error {
	e.V = binary.LittleEndian.Uint64(buf)
	return nil
}

func (e *countedElem) EncodingSizeSSZ() int { return 8 }

func (e *countedElem) Clone() clonable.Clonable { return &countedElem{} }

func (e *countedElem) HashSSZ() ([32]byte, error) {
	countedHashes.Add(1)
	return merkle_tree.Uint64Root(e.V + 1), nil
}

func newCachedList(values ...uint64) *ListSSZ[*countedElem] {
	list := NewStaticProgressiveListSSZWithDecodeLimit[*countedElem](1<<20, 8)
	list.cacheElementRoots = true
	for _, v := range values {
		list.Append(&countedElem{V: v})
	}
	return list
}

func sequence(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = uint64(i)
	}
	return values
}

func explicitRoot(t *testing.T, list *ListSSZ[*countedElem]) [32]byte {
	t.Helper()
	root, err := list.HashSSZProgressive(func(e *countedElem) ([32]byte, error) { return e.HashSSZ() })
	require.NoError(t, err)
	return root
}

func requireRoots(t *testing.T, list *ListSSZ[*countedElem]) {
	t.Helper()
	want := explicitRoot(t, list)
	got, err := list.HashSSZProgressive(nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	legacy, err := list.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, legacy)
}

func hashesDuring(t *testing.T, list *ListSSZ[*countedElem]) int64 {
	t.Helper()
	countedHashes.Store(0)
	_, err := list.HashSSZProgressive(nil)
	require.NoError(t, err)
	n := countedHashes.Load()
	countedHashes.Store(0)
	return n
}

func TestElementRootCacheRehashCounts(t *testing.T) {
	const n = 100
	list := newCachedList(sequence(n)...)
	require.EqualValues(t, n, hashesDuring(t, list))
	requireRoots(t, list)

	list.Set(5, &countedElem{V: 1000})
	require.EqualValues(t, 1, hashesDuring(t, list))
	requireRoots(t, list)

	list.Append(&countedElem{V: 1001})
	require.EqualValues(t, 1, hashesDuring(t, list))
	requireRoots(t, list)

	for name, del := range map[string]uint64{"first": 0, "middle": 50, "last": 1001, "no match": 5000} {
		list.DeleteFunc(func(e *countedElem) bool { return e.V == del })
		require.EqualValues(t, 0, hashesDuring(t, list), name)
		requireRoots(t, list)
	}

	cpy := list.ShallowCopy()
	require.EqualValues(t, 0, hashesDuring(t, cpy))
	cpy.Set(7, &countedElem{V: 2000})
	require.EqualValues(t, 1, hashesDuring(t, cpy))
	require.EqualValues(t, 0, hashesDuring(t, list))
	requireRoots(t, cpy)
	requireRoots(t, list)
}

func TestElementRootCacheCutTruncateKeepRoots(t *testing.T) {
	list := newCachedList(sequence(40)...)
	hashesDuring(t, list)
	list.Cut(3)
	require.EqualValues(t, 0, hashesDuring(t, list))
	requireRoots(t, list)
	list.Truncate(10)
	require.EqualValues(t, 0, hashesDuring(t, list))
	requireRoots(t, list)
	list.Set(2, &countedElem{V: 99})
	require.EqualValues(t, 1, hashesDuring(t, list))
	requireRoots(t, list)
}

func TestElementRootCacheGetThenSetReplacement(t *testing.T) {
	list := newCachedList(sequence(10)...)
	hashesDuring(t, list)
	old := list.Get(4)
	list.Set(4, &countedElem{V: old.V + 100})
	requireRoots(t, list)
	require.EqualValues(t, 0, hashesDuring(t, list))
}

func TestElementRootCacheCopiesAreIndependent(t *testing.T) {
	src := newCachedList(sequence(20)...)
	srcRoot, err := src.HashSSZProgressive(nil)
	require.NoError(t, err)

	cpy := src.ShallowCopy()
	cpy.Set(3, &countedElem{V: 500})
	cpyRoot, err := cpy.HashSSZProgressive(nil)
	require.NoError(t, err)
	require.NotEqual(t, srcRoot, cpyRoot)
	again, err := src.HashSSZProgressive(nil)
	require.NoError(t, err)
	require.Equal(t, srcRoot, again)

	src.Append(&countedElem{V: 600})
	requireRoots(t, src)
	requireRoots(t, cpy)
	again, err = cpy.HashSSZProgressive(nil)
	require.NoError(t, err)
	require.Equal(t, cpyRoot, again)
}

func TestElementRootCacheBypassedByExplicitHasher(t *testing.T) {
	list := newCachedList(sequence(10)...)
	hashesDuring(t, list)
	countedHashes.Store(0)
	explicitRoot(t, list)
	require.EqualValues(t, 10, countedHashes.Load())
}

func TestElementRootCacheValueCopyDoesNotUseCache(t *testing.T) {
	list := newCachedList(sequence(10)...)
	hashesDuring(t, list)
	value := *list
	require.EqualValues(t, 10, hashesDuring(t, &value))
}

func TestElementRootCacheRandomized(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	type live struct {
		list   *ListSSZ[*countedElem]
		values []uint64
	}
	lives := []*live{{list: newCachedList(sequence(30)...), values: sequence(30)}}
	next := uint64(10_000)

	for step := range 3000 {
		l := lives[rng.Intn(len(lives))]
		switch op := rng.Intn(9); op {
		case 0:
			if len(l.values) > 0 {
				i := rng.Intn(len(l.values))
				next++
				l.list.Set(i, &countedElem{V: next})
				l.values[i] = next
			}
		case 1:
			next++
			l.list.Append(&countedElem{V: next})
			l.values = append(l.values, next)
		case 2:
			mod := uint64(rng.Intn(6) + 2)
			l.list.DeleteFunc(func(e *countedElem) bool { return e.V%mod == 0 })
			l.values = slices.DeleteFunc(l.values, func(v uint64) bool { return v%mod == 0 })
		case 3:
			k := rng.Intn(len(l.values) + 1)
			l.list.Truncate(k)
			l.values = l.values[:k]
		case 4:
			k := rng.Intn(len(l.values) + 1)
			l.list.Cut(k)
			l.values = slices.Clone(l.values[k:])
		case 5:
			if rng.Intn(10) == 0 {
				l.list.Clear()
				l.values = nil
			}
		case 6:
			count := rng.Intn(40)
			buf := make([]byte, 0, count*8)
			values := make([]uint64, count)
			for i := range values {
				next++
				values[i] = next
				buf = binary.LittleEndian.AppendUint64(buf, next)
			}
			require.NoError(t, l.list.DecodeSSZ(buf, 0))
			l.values = values
		case 7:
			if len(lives) < 4 {
				lives = append(lives, &live{list: l.list.ShallowCopy(), values: slices.Clone(l.values)})
			} else {
				lives[rng.Intn(len(lives))] = &live{list: l.list.ShallowCopy(), values: slices.Clone(l.values)}
			}
		case 8:
			_, err := l.list.HashSSZProgressive(nil)
			require.NoError(t, err)
		}
		for _, other := range lives {
			fresh := newCachedList(other.values...)
			want := explicitRoot(t, fresh)
			require.Equal(t, other.list.Len(), len(other.values), "step %d", step)
			got, err := other.list.HashSSZProgressive(nil)
			require.NoError(t, err, "step %d", step)
			require.Equal(t, want, got, "step %d", step)
		}
	}
}

func TestElementRootCacheConcurrentHashAndShallowCopy(t *testing.T) {
	list := newCachedList(sequence(500)...)
	_, err := list.HashSSZProgressive(nil)
	require.NoError(t, err)
	list.Set(3, &countedElem{V: 77})
	want := explicitRoot(t, list)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			got, err := list.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
			cpy := list.ShallowCopy()
			got, err = cpy.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
	wg.Wait()
}

func TestElementRootCacheColdSiblings(t *testing.T) {
	src := newCachedList(sequence(500)...)
	copies := make([]*ListSSZ[*countedElem], 6)
	for i := range copies {
		copies[i] = src.ShallowCopy()
	}
	want := explicitRoot(t, src)

	var wg sync.WaitGroup
	for _, l := range append([]*ListSSZ[*countedElem]{src}, copies...) {
		wg.Go(func() {
			got, err := l.HashSSZProgressive(nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
	wg.Wait()

	for i, l := range append([]*ListSSZ[*countedElem]{src}, copies...) {
		wg.Go(func() {
			l.Set(i, &countedElem{V: uint64(9000 + i)})
			l.Append(&countedElem{V: uint64(9100 + i)})
			_, err := l.HashSSZProgressive(nil)
			require.NoError(t, err)
		})
	}
	wg.Wait()
	for _, l := range append([]*ListSSZ[*countedElem]{src}, copies...) {
		requireRoots(t, l)
	}
}

func TestElementRootCacheOptInSurvives(t *testing.T) {
	warm := func() *ListSSZ[*countedElem] {
		list := newCachedList(sequence(10)...)
		hashesDuring(t, list)
		return list
	}
	encoded := func(values ...uint64) []byte {
		var buf []byte
		for _, v := range values {
			buf = binary.LittleEndian.AppendUint64(buf, v)
		}
		return buf
	}
	requireOptedInAndReset := func(t *testing.T, list *ListSSZ[*countedElem], wantLen int) {
		t.Helper()
		require.True(t, list.cacheElementRoots)
		require.Equal(t, wantLen, list.Len())
		require.EqualValues(t, wantLen, hashesDuring(t, list))
		requireRoots(t, list)
		list.Append(&countedElem{V: 424242})
		require.EqualValues(t, 1, hashesDuring(t, list))
		requireRoots(t, list)
	}

	t.Run("Clone", func(t *testing.T) {
		c := warm().Clone().(*ListSSZ[*countedElem])
		require.True(t, c.cacheElementRoots)
		c.Append(&countedElem{V: 1})
		require.EqualValues(t, 1, hashesDuring(t, c))
	})
	t.Run("CloneTo", func(t *testing.T) {
		var c ListSSZ[*countedElem]
		warm().CloneTo(&c)
		require.True(t, c.cacheElementRoots)
		c.Append(&countedElem{V: 1})
		require.EqualValues(t, 1, hashesDuring(t, &c))
	})
	t.Run("ShallowCopyTo", func(t *testing.T) {
		var c ListSSZ[*countedElem]
		warm().ShallowCopyTo(&c)
		require.True(t, c.cacheElementRoots)
		require.EqualValues(t, 0, hashesDuring(t, &c))
	})
	t.Run("EnsureStaticProgressive", func(t *testing.T) {
		list := warm()
		list.EnsureStaticProgressive(100, 8)
		require.True(t, list.cacheElementRoots)
		requireRoots(t, list)
		list.Set(1, &countedElem{V: 7777})
		require.EqualValues(t, 1, hashesDuring(t, list))
	})
	t.Run("DecodeSSZ", func(t *testing.T) {
		list := warm()
		require.NoError(t, list.DecodeSSZ(encoded(sequenceFrom(100, 10)...), 0))
		requireOptedInAndReset(t, list, 10)
	})
	t.Run("DecodeSSZStrict", func(t *testing.T) {
		list := warm()
		require.NoError(t, list.DecodeSSZStrict(encoded(sequenceFrom(100, 10)...), 0))
		requireOptedInAndReset(t, list, 10)
	})
	t.Run("JSON array", func(t *testing.T) {
		list := warm()
		require.NoError(t, json.Unmarshal([]byte(`[{"V":100},{"V":101},{"V":102},{"V":103},{"V":104},{"V":105},{"V":106},{"V":107},{"V":108},{"V":109}]`), list))
		requireOptedInAndReset(t, list, 10)
	})
	t.Run("JSON null then refill", func(t *testing.T) {
		list := warm()
		require.NoError(t, json.Unmarshal([]byte(`null`), list))
		require.Zero(t, list.Len())
		for _, v := range sequenceFrom(100, 10) {
			list.Append(&countedElem{V: v})
		}
		requireOptedInAndReset(t, list, 10)
	})
	t.Run("Clear then refill", func(t *testing.T) {
		list := warm()
		list.Clear()
		require.Zero(t, list.Len())
		for _, v := range sequenceFrom(100, 10) {
			list.Append(&countedElem{V: v})
		}
		requireOptedInAndReset(t, list, 10)
	})
}

func sequenceFrom(start uint64, n int) []uint64 {
	values := sequence(n)
	for i := range values {
		values[i] += start
	}
	return values
}

func TestElementRootCacheJSONSameLengthDecode(t *testing.T) {
	list := newCachedList(1, 2)
	hashesDuring(t, list)
	require.NoError(t, json.Unmarshal([]byte(`[{"V":5},{"V":6}]`), list))
	requireRoots(t, list)
}

func TestElementRootCacheTruncateExtendWithinCapacity(t *testing.T) {
	list := newCachedList(0, 1, 2)
	list.Append(&countedElem{V: 3})
	list.Truncate(3)
	requireRoots(t, list)
	list.Truncate(4)
	list.Set(0, &countedElem{V: 99})
	list.Truncate(3)
	requireRoots(t, list)
}

func TestElementRootCacheDeleteFuncNoMatchKeepsSharedBacking(t *testing.T) {
	src := newCachedList(sequence(10)...)
	hashesDuring(t, src)
	cpy := src.ShallowCopy()
	require.Same(t, src.progressiveRoot.elements, cpy.progressiveRoot.elements)

	require.False(t, cpy.DeleteFunc(func(e *countedElem) bool { return e.V == 5000 }))
	require.Same(t, src.progressiveRoot.elements, cpy.progressiveRoot.elements)
	require.EqualValues(t, 0, hashesDuring(t, cpy))
	requireRoots(t, src)
	requireRoots(t, cpy)
}

func TestElementRootCacheShallowCopyAllocs(t *testing.T) {
	cached := newCachedList(sequence(100)...)
	plain := newCachedList(sequence(100)...)
	plain.cacheElementRoots = false
	plain.progressiveRoot = nil
	plain.invalidateRoots()
	for _, l := range []*ListSSZ[*countedElem]{cached, plain} {
		_, err := l.HashSSZProgressive(nil)
		require.NoError(t, err)
	}
	cachedAllocs := testing.AllocsPerRun(100, func() { cached.ShallowCopy() })
	plainAllocs := testing.AllocsPerRun(100, func() { plain.ShallowCopy() })
	require.LessOrEqual(t, cachedAllocs, plainAllocs)
}

func TestPQRegistrationListsEnableElementRootCache(t *testing.T) {
	require.True(t, NewValidatorPQRegistrationList(16).cacheElementRoots)
	require.True(t, NewBuilderPQRegistrationList(16).cacheElementRoots)
	require.False(t, NewStaticProgressiveListSSZ[*PendingPartialWithdrawal](16, SizePendingPartialWithdrawal).cacheElementRoots)
}
