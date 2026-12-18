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
	"sync"
	"sync/atomic"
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

	// Middle insert keeps order: a lower txIdx written after a higher one (an out-of-order re-run
	// write) lands between existing cells, not at the end.
	var mi cellStore[int]
	mi.Set(0, cell(0, 0))
	mi.Set(2, cell(0, 20))
	mi.Set(1, cell(0, 11))
	got := []int{}
	mi.Descend(1<<30, func(_ int, v *WriteCell[int]) bool { got = append(got, v.Value); return true })
	require.Equal(t, []int{20, 11, 0}, got, "descending by txIdx 2,1,0")

	s.reset()
	require.Equal(t, 0, s.Len())
	s.Set(0, cell(0, 7))
	require.Equal(t, 1, s.Len())
}

func TestCellStorePromotesPastBackstop(t *testing.T) {
	var s cellStore[int]
	for i := range cellLinearMax + 10 {
		s.Set(i, cell(0, i))
	}
	require.Equal(t, cellLinearMax+10, s.Len())
	c, ok := s.Get(cellLinearMax + 5)
	require.True(t, ok)
	require.Equal(t, cellLinearMax+5, c.Value)
}

// Readers of a promoted path see ordered, consistent cells while a writer replaces cells in place.
func TestCellStorePromotedConcurrentReadWrite(t *testing.T) {
	var s cellStore[int]
	n := cellLinearMax + 64
	for i := range n {
		s.Set(i, cell(0, i))
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for !stop.Load() {
				if c, ok := s.Get(n / 2); ok && c.Value != n/2 {
					t.Errorf("Get: key %d holds %d", n/2, c.Value)
					return
				}
				prev := n + 1
				s.Descend(n, func(k int, v *WriteCell[int]) bool {
					if k >= prev || v.Value != k {
						t.Errorf("Descend: k=%d prev=%d v=%d", k, prev, v.Value)
					}
					prev = k
					return true
				})
				prev = -1
				s.Scan(func(k int, v *WriteCell[int]) bool {
					if k <= prev || v.Value != k {
						t.Errorf("Scan: k=%d prev=%d v=%d", k, prev, v.Value)
					}
					prev = k
					return true
				})
				_ = s.Len()
			}
		})
	}
	for round := range 100 {
		for i := range n {
			s.Set(i, cell(Incarnation(round+1), i))
		}
	}
	stop.Store(true)
	wg.Wait()
}

func TestCellStorePromotedWriteDoesNotCopy(t *testing.T) {
	var s cellStore[int]
	for i := range cellLinearMax + 10 {
		s.Set(i, cell(0, i))
	}
	c := cell(1, 0)
	allocs := testing.AllocsPerRun(50, func() { s.Set(cellLinearMax+5, c) })
	require.Zero(t, allocs)
	got, ok := s.Get(cellLinearMax + 5)
	require.True(t, ok)
	require.Same(t, c, got)
}

// After the backing has grown, reset keeps it (length 0, capacity retained) and re-appending the
// same number of cells allocates nothing: an in-place append writes the slot and releases the
// length without a new snap or a new backing. The cells are pre-built so only the store's own
// allocation is measured.
func TestCellStoreAppendInPlaceZeroAlloc(t *testing.T) {
	var s cellStore[int]
	cells := make([]*WriteCell[int], cellLinearMax)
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
	require.Equal(t, cellLinearMax, s.Len())
}

// With WriteCells pooled, a full write cycle — draw a cell from the store, fill it, append —
// allocates nothing after warmup: reset harvests the block's cells into the free-list, newCell
// draws them back, and the append stays in place.
func TestCellStoreWriteCellPooledZeroAlloc(t *testing.T) {
	var s cellStore[int]
	for i := range cellLinearMax {
		c := s.newCell()
		c.Value = i
		s.Set(i, c)
	}
	s.reset()

	allocs := testing.AllocsPerRun(50, func() {
		s.reset()
		for i := range cellLinearMax {
			c := s.newCell()
			c.Value = i
			s.Set(i, c)
		}
	})
	require.Zero(t, allocs, "pooled cells plus in-place append must not allocate")
	require.Equal(t, cellLinearMax, s.Len())
}

// A lock-free reader scanning the store while a writer appends and promotes must never
// race or tear. Run under -race.
func TestCellStoreLockFreeReadUnderWrite(t *testing.T) {
	var s cellStore[int]
	s.Set(0, cell(0, 0))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i < cellLinearMax*2; i++ {
			s.Set(i, cell(0, i))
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
