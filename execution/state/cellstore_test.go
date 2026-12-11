// Copyright 2024 The Erigon Authors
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

package state

import (
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func cell(inc Incarnation, v int) *WriteCell[int] {
	c := &WriteCell[int]{Value: v}
	c.setState(inc, FlagDone)
	return c
}

func TestCellStoreBasic(t *testing.T) {
	var s cellStore[int]
	require.Equal(t, 0, s.Len())
	_, ok := s.Get(5)
	require.False(t, ok)

	for i := range 5 {
		s.Set(i, cell(0, i*10))
	}
	require.Equal(t, 5, s.Len())
	c, ok := s.Get(3)
	require.True(t, ok)
	require.Equal(t, 30, c.Value)

	var floor *WriteCell[int]
	s.Descend(3, func(_ int, v *WriteCell[int]) bool { floor = v; return false })
	require.Equal(t, 30, floor.Value)
	s.Descend(100, func(_ int, v *WriteCell[int]) bool { floor = v; return false })
	require.Equal(t, 40, floor.Value)
	floor = nil
	s.Descend(-1, func(_ int, v *WriteCell[int]) bool { floor = v; return false })
	require.Nil(t, floor, "floor below the lowest key yields nothing")

	// A higher-incarnation replace at an existing txIdx supersedes the old cell.
	old, _ := s.Get(3)
	s.Set(3, cell(1, 999))
	require.True(t, old.superseded())
	c, _ = s.Get(3)
	require.Equal(t, 999, c.Value)

	// Middle insert keeps order.
	s.Delete(1)
	s.Set(1, cell(0, 11))
	got := []int{}
	s.Descend(1<<30, func(_ int, v *WriteCell[int]) bool { got = append(got, v.Value); return true })
	require.Equal(t, []int{40, 999, 20, 11, 0}, got, "descending by txIdx 4,3,2,1,0")

	s.reset()
	require.Equal(t, 0, s.Len())
	s.Set(0, cell(0, 7))
	require.Equal(t, 1, s.Len())
}

// longPath is a path written by most txs of a large block, such as a busy sender.
const longPath = 1000

func TestCellStoreLongPath(t *testing.T) {
	var s cellStore[int]
	for i := range longPath + 10 {
		s.Set(i, cell(0, i))
	}
	require.Equal(t, longPath+10, s.Len())
	c, ok := s.Get(longPath + 5)
	require.True(t, ok)
	require.Equal(t, longPath+5, c.Value)
}

// After the backing has grown, reset keeps it (length 0, capacity retained) and re-appending the
// same number of cells allocates nothing: an in-place append writes the slot and releases the
// length without a new snap or a new backing. The cells are pre-built so only the store's own
// allocation is measured.
func TestCellStoreAppendInPlaceZeroAlloc(t *testing.T) {
	var s cellStore[int]
	cells := make([]*WriteCell[int], cellChunkCap)
	for i := range cells {
		cells[i] = cell(0, i)
	}
	for i := range cells {
		s.Set(i, cells[i]) // warm the backing to capacity
	}

	allocs := testing.AllocsPerRun(50, func() {
		s.reset()
		for i := range cells {
			s.Set(i, cells[i])
		}
	})
	require.Zero(t, allocs, "re-appending within retained capacity must not allocate")
	require.Equal(t, cellChunkCap, s.Len())
}

// With WriteCells pooled, a full write cycle — draw a cell from the store, fill it, append —
// allocates nothing after warmup: reset harvests the block's cells into the free-list, newCell
// draws them back, and the append stays in place.
func TestCellStoreWriteCellPooledZeroAlloc(t *testing.T) {
	var s cellStore[int]
	for i := range cellChunkCap {
		c := s.newCell()
		c.Value = i
		s.Set(i, c)
	}
	s.reset()

	allocs := testing.AllocsPerRun(50, func() {
		s.reset()
		for i := range cellChunkCap {
			c := s.newCell()
			c.Value = i
			s.Set(i, c)
		}
	})
	require.Zero(t, allocs, "pooled cells plus in-place append must not allocate")
	require.Equal(t, cellChunkCap, s.Len())
}

// A lock-free reader scanning the store while a writer appends and replaces must never
// race or tear. Run under -race.
func TestCellStoreLockFreeReadUnderWrite(t *testing.T) {
	var s cellStore[int]
	s.Set(0, cell(0, 0))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i < longPath*2; i++ {
			s.Set(i, cell(0, i))
			s.Set(i/2, cell(1, i))
		}
	}()

	for {
		select {
		case <-done:
			return
		default:
			var last int
			s.Descend(1<<30, func(_ int, v *WriteCell[int]) bool { last = v.Value; return false })
			_ = last
			if c, ok := s.Get(0); ok {
				_ = c.Value
			}
		}
	}
}

// Re-running a tx replaces its cell in place: no new snap, no copy of the path.
func TestCellStoreReplaceInPlaceZeroAlloc(t *testing.T) {
	var s cellStore[int]
	for i := range longPath {
		s.Set(i, cell(0, i))
	}
	snap := s.pub.Load()
	next := cell(1, -1)
	allocs := testing.AllocsPerRun(50, func() { s.Set(longPath/2, next) })
	require.Zero(t, allocs)
	require.Same(t, snap, s.pub.Load())
	c, ok := s.Get(longPath / 2)
	require.True(t, ok)
	require.Equal(t, -1, c.Value)
	require.Equal(t, longPath, s.Len())
}

// Random inserts, replaces and deletes, mostly near the tail as out-of-order txs write, must
// leave the store equal to a plain sorted model for Get, Descend, Scan and Len.
func TestCellStoreMatchesModel(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for round := range 20 {
		var s cellStore[int]
		model := map[int]int{}
		top := 0
		for op := range 3000 {
			var tx int
			if rng.Intn(4) == 0 {
				tx = rng.Intn(top + 1)
			} else {
				tx = max(top-rng.Intn(16), 0)
				top++
			}
			if rng.Intn(10) == 0 {
				s.Delete(tx)
				delete(model, tx)
			} else {
				s.Set(tx, cell(Incarnation(op%7), op))
				model[tx] = op
			}
			if op%97 != 0 {
				continue
			}
			keys := slices.Sorted(maps.Keys(model))
			require.Equal(t, len(keys), s.Len(), "round %d op %d", round, op)
			var got []int
			s.Scan(func(k int, v *WriteCell[int]) bool {
				require.Equal(t, model[k], v.Value)
				got = append(got, k)
				return true
			})
			require.Equal(t, keys, append([]int(nil), got...), "round %d op %d", round, op)
			for range 20 {
				pivot := rng.Intn(top + 2)
				want, ok := -1, false
				for _, k := range keys {
					if k <= pivot {
						want, ok = k, true
					}
				}
				gotK, gotOK := -1, false
				s.Descend(pivot, func(k int, _ *WriteCell[int]) bool { gotK, gotOK = k, true; return false })
				require.Equal(t, ok, gotOK, "pivot %d", pivot)
				require.Equal(t, want, gotK, "pivot %d", pivot)
				c, found := s.Get(pivot)
				_, inModel := model[pivot]
				require.Equal(t, inModel, found)
				if found {
					require.Equal(t, model[pivot], c.Value)
				}
			}
		}
		s.reset()
		require.Zero(t, s.Len())
	}
}
