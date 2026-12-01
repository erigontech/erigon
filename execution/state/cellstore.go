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
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/tidwall/btree"
)

// cellLinearMax is the per-path version count up to which a cellStore keeps its cells in a
// flat sorted slice. A flat slice is the fastest representation for the floor-read hot path at
// every realistic size (contiguous binary search beats btree pointer-chasing, and a plain
// atomic load beats an RWMutex RLock whose atomic-RMW serialises concurrent readers), so
// production — where a per-block path holds only a handful of versions — stays on it,
// lock-free. The threshold only keeps a pathologically long path O(log n) by promoting it to a
// copy-on-write btree; that never fires in production. Tunable (CELL_LINEAR_MAX).
var cellLinearMax = dbg.EnvInt("CELL_LINEAR_MAX", 256)

// cellSnap is an immutable published snapshot of one account path's cells, ordered by TxIndex
// ascending. Exactly one representation is set: the flat slice (idx/cells) below cellLinearMax,
// or the btree above it. Readers load it atomically and scan with no lock.
type cellSnap[T any] struct {
	idx   []int
	cells []*WriteCell[T]
	tree  *btree.Map[int, *WriteCell[T]]
}

func (s *cellSnap[T]) length() int {
	if s == nil {
		return 0
	}
	if s.tree != nil {
		return s.tree.Len()
	}
	return len(s.idx)
}

// cellStore is one account path's multi-version cell store, replacing the bare btree.Map the
// version map kept per path. Writers hold the account's write lock and mutate private state,
// then publish an immutable snapshot; readers load the snapshot and scan it with no lock. The
// method set mirrors the btree.Map subset the version map used, so its call sites are unchanged.
//
// Growth is in place: a new highest-txIdx cell is appended into the backing slice, which the
// published snapshot shares (copy-on-write). An old reader holds a shorter snapshot and never
// scans the appended index, so the append is not visible to it and never a torn read; a realloc
// leaves the old backing intact for old readers. Only a mutation of a position an old snapshot
// still scans — a middle insert (shift) or a same-txIdx replace — copies to a fresh slice.
type cellStore[T any] struct {
	idx   []int
	cells []*WriteCell[T]
	tree  *btree.Map[int, *WriteCell[T]]
	pub   atomic.Pointer[cellSnap[T]]
}

// linearFloor returns the position of the highest key <= pivot in a sorted slice, or -1.
func linearFloor(idx []int, pivot int) int {
	lo, hi := 0, len(idx)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx[mid] <= pivot {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

// linearAt returns the insertion position of txIdx and whether it is already present.
func linearAt(idx []int, txIdx int) (int, bool) {
	lo, hi := 0, len(idx)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx[mid] < txIdx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < len(idx) && idx[lo] == txIdx
}

func (s *cellStore[T]) Len() int { return s.pub.Load().length() }

func (s *cellStore[T]) Get(txIdx int) (*WriteCell[T], bool) {
	snap := s.pub.Load()
	if snap == nil {
		return nil, false
	}
	if snap.tree != nil {
		return snap.tree.Get(txIdx)
	}
	if i, ok := linearAt(snap.idx, txIdx); ok {
		return snap.cells[i], true
	}
	return nil, false
}

// Scan walks every cell in ascending index order, calling iter until it returns false.
// Matches btree.Map[int,*WriteCell[T]].Scan.
func (s *cellStore[T]) Scan(iter func(k int, v *WriteCell[T]) bool) {
	snap := s.pub.Load()
	if snap == nil {
		return
	}
	if snap.tree != nil {
		snap.tree.Scan(iter)
		return
	}
	for i := range snap.idx {
		if !iter(snap.idx[i], snap.cells[i]) {
			return
		}
	}
}

// Descend walks every cell with index <= pivot in descending index order, calling iter until it
// returns false. Matches btree.Map[int,*WriteCell[T]].Descend.
func (s *cellStore[T]) Descend(pivot int, iter func(k int, v *WriteCell[T]) bool) {
	snap := s.pub.Load()
	if snap == nil {
		return
	}
	if snap.tree != nil {
		snap.tree.Descend(pivot, iter)
		return
	}
	for i := linearFloor(snap.idx, pivot); i >= 0; i-- {
		if !iter(snap.idx[i], snap.cells[i]) {
			return
		}
	}
}

// Set inserts or replaces the cell at txIdx. Caller holds the account write lock. When a
// higher-incarnation cell replaces one at the same txIdx the old cell is orphaned (readers
// holding an earlier snapshot keep seeing it), so it is marked superseded — the signal mark()
// uses to still reject a stale mark the old in-place incarnation bump used to catch.
func (s *cellStore[T]) Set(txIdx int, c *WriteCell[T]) {
	if s.tree != nil {
		if old, ok := s.tree.Get(txIdx); ok && c.loadInc() > old.loadInc() {
			old.state.Or(supersededCell)
		}
		s.tree.Set(txIdx, c)
		s.pub.Store(&cellSnap[T]{tree: s.tree.Copy()})
		return
	}
	i, found := linearAt(s.idx, txIdx)
	if found {
		if c.loadInc() > s.cells[i].loadInc() {
			s.cells[i].state.Or(supersededCell)
		}
		cells := make([]*WriteCell[T], len(s.cells))
		copy(cells, s.cells)
		cells[i] = c
		s.cells = cells
		s.pub.Store(&cellSnap[T]{idx: s.idx, cells: cells})
		return
	}
	n := len(s.idx)
	if i == n {
		// Append in place: a shorter published snapshot never scans index n, so growing the
		// shared backing (or reallocating, which keeps the old backing for old readers) is safe.
		s.idx = append(s.idx, txIdx)
		s.cells = append(s.cells, c)
		if n+1 > cellLinearMax {
			s.promote(s.idx, s.cells)
			return
		}
		s.pub.Store(&cellSnap[T]{idx: s.idx, cells: s.cells})
		return
	}
	idx := make([]int, n+1)
	cells := make([]*WriteCell[T], n+1)
	copy(idx, s.idx[:i])
	copy(cells, s.cells[:i])
	idx[i], cells[i] = txIdx, c
	copy(idx[i+1:], s.idx[i:])
	copy(cells[i+1:], s.cells[i:])
	if n+1 > cellLinearMax {
		s.promote(idx, cells)
		return
	}
	s.idx, s.cells = idx, cells
	s.pub.Store(&cellSnap[T]{idx: idx, cells: cells})
}

// promote moves the store from the flat slice to a btree once the path grows past cellLinearMax,
// and publishes an isolated snapshot. Caller holds the write lock. Never fires in production.
func (s *cellStore[T]) promote(idx []int, cells []*WriteCell[T]) {
	s.tree = &btree.Map[int, *WriteCell[T]]{}
	for i := range idx {
		s.tree.Set(idx[i], cells[i])
	}
	s.idx, s.cells = nil, nil
	s.pub.Store(&cellSnap[T]{tree: s.tree.Copy()})
}

// Delete removes the cell at txIdx if present. Caller holds the account write lock.
func (s *cellStore[T]) Delete(txIdx int) {
	if s.tree != nil {
		s.tree.Delete(txIdx)
		s.pub.Store(&cellSnap[T]{tree: s.tree.Copy()})
		return
	}
	i, found := linearAt(s.idx, txIdx)
	if !found {
		return
	}
	n := len(s.idx)
	idx := make([]int, n-1)
	cells := make([]*WriteCell[T], n-1)
	copy(idx, s.idx[:i])
	copy(cells, s.cells[:i])
	copy(idx[i:], s.idx[i+1:])
	copy(cells[i:], s.cells[i+1:])
	s.idx, s.cells = idx, cells
	s.pub.Store(&cellSnap[T]{idx: idx, cells: cells})
}

// reset returns the store to empty so its AccountEntry can back a different address next block.
// The flat backing is kept (len 0, capacity reused); the btree and published snapshot are
// dropped. Called at block end (both applied and committed), so no reader holds the snapshot.
func (s *cellStore[T]) reset() {
	s.idx = s.idx[:0]
	s.cells = s.cells[:0]
	s.tree = nil
	s.pub.Store(nil)
}
