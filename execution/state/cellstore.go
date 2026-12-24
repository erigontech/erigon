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
	"slices"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/tidwall/btree"
)

// cellLinearMax is the per-path version count up to which a cellStore keeps its cells in a flat
// sorted slice. A flat slice is the fastest representation for the floor-read hot path at every
// realistic size (contiguous binary search beats btree pointer-chasing, and a plain atomic load
// beats an RWMutex RLock whose atomic-RMW serialises concurrent readers), so a path with a handful
// of versions per block stays on it, lock-free. The threshold only keeps a long path, such as a
// sender with hundreds of txs in one block, O(log n) by promoting it to a btree, which is read
// under its own lock. Tunable (CELL_LINEAR_MAX).
var cellLinearMax = dbg.EnvInt("CELL_LINEAR_MAX", 256)

const cellInitCap = 4

// cellSnap is the published state of one account path's cells, ordered by TxIndex ascending. It
// is the cellStore's only representation — the store is just an atomic pointer to it. idx/cells
// are a shared backing array sized to capacity; n is the live length, so the live cells are
// idx[:n]/cells[:n]. Above cellLinearMax a btree replaces the flat slice. Readers load the snap
// and then its length with no lock; a btree is read under its read lock.
//
// The common mutation, appending a higher-txIdx cell, extends the snap in place: it writes the
// next backing slot and then releases n (n.Store). A reader that has not yet observed the new n
// cannot read the slot — it is invisible until the length moves — so the append needs no copy and
// no new snap. Every other flat mutation (grow past capacity, middle insert, same-txIdx replace,
// delete, promote) publishes a fresh snap, leaving the one older readers hold untouched.
type cellSnap[T any] struct {
	idx   []int
	cells []*WriteCell[T]
	n     atomic.Int64
	tree  *cellTree[T]
}

// cellTree is a promoted path. It is changed in place under mu: copying the tree on every write
// costs a hot path, written by most txs of a block, several node copies per write.
type cellTree[T any] struct {
	mu sync.RWMutex
	m  btree.Map[int, *WriteCell[T]]
}

func (s *cellSnap[T]) length() int {
	if s == nil {
		return 0
	}
	if t := s.tree; t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		return t.m.Len()
	}
	return int(s.n.Load())
}

type cellStore[T any] struct {
	pub atomic.Pointer[cellSnap[T]]
	// free recycles WriteCells across blocks: reset harvests a block's live cells into it and
	// newCell draws from it. Touched only by the single writer (under the account write lock) and
	// at the block seam, so it needs no synchronisation. It travels with the pooled AccountEntry.
	free []*WriteCell[T]
}

// newCell returns a WriteCell for a fresh write — recycled from the free-list when one is
// available, else allocated. It is zeroed, so a caller sets only the fields it needs. Caller
// holds the account write lock.
func (s *cellStore[T]) newCell() *WriteCell[T] {
	n := len(s.free)
	if n == 0 {
		c := &WriteCell[T]{}
		c.flushInc.Store(-1)
		return c
	}
	c := s.free[n-1]
	s.free[n-1] = nil
	s.free = s.free[:n-1]
	c.flushInc.Store(-1)
	return c
}

// linearFloor returns the position of the highest key <= pivot in a sorted slice, or -1.
func linearFloor(idx []int, pivot int) int {
	i, found := slices.BinarySearch(idx, pivot)
	if found {
		return i
	}
	return i - 1
}

// linearAt returns the insertion position of txIdx and whether it is already present.
func linearAt(idx []int, txIdx int) (int, bool) {
	return slices.BinarySearch(idx, txIdx)
}

func (s *cellStore[T]) Len() int { return s.pub.Load().length() }

func (s *cellStore[T]) Get(txIdx int) (*WriteCell[T], bool) {
	snap := s.pub.Load()
	if snap == nil {
		return nil, false
	}
	if t := snap.tree; t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		return t.m.Get(txIdx)
	}
	n := int(snap.n.Load())
	if i, ok := linearAt(snap.idx[:n], txIdx); ok {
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
	if t := snap.tree; t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		t.m.Scan(iter)
		return
	}
	n := int(snap.n.Load())
	for i := range n {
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
	if t := snap.tree; t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		t.m.Descend(pivot, iter)
		return
	}
	n := int(snap.n.Load())
	for i := linearFloor(snap.idx[:n], pivot); i >= 0; i-- {
		if !iter(snap.idx[i], snap.cells[i]) {
			return
		}
	}
}

// Set inserts or replaces the cell at txIdx. Caller holds the account write lock. When a
// higher-incarnation cell replaces one at the same txIdx the old cell is orphaned (readers holding
// an earlier snapshot keep seeing it), so it is marked superseded — the signal mark() uses to
// still reject a stale mark the old in-place incarnation bump used to catch.
func (s *cellStore[T]) Set(txIdx int, c *WriteCell[T]) {
	cur := s.pub.Load()
	if cur != nil && cur.tree != nil {
		t := cur.tree
		t.mu.Lock()
		defer t.mu.Unlock()
		if old, ok := t.m.Get(txIdx); ok && c.loadInc() > old.loadInc() {
			old.state.Or(supersededCell)
		}
		t.m.Set(txIdx, c)
		return
	}

	var idx []int
	var cells []*WriteCell[T]
	n := 0
	if cur != nil {
		idx, cells, n = cur.idx, cur.cells, int(cur.n.Load())
	}

	i, found := linearAt(idx[:n], txIdx)
	if found {
		// Replace a live position: readers scan index i, so copy rather than mutate in place.
		if c.loadInc() > cells[i].loadInc() {
			cells[i].state.Or(supersededCell)
		}
		ncells := make([]*WriteCell[T], len(cells))
		copy(ncells, cells)
		ncells[i] = c
		s.publish(idx, ncells, n)
		return
	}

	if i == n && cur != nil && n < len(idx) && n+1 <= cellLinearMax {
		// Append in place: write the slot, then release n. The new cell is invisible to a reader
		// until it observes the moved length, and no reader scans a slot past n, so no copy and no
		// new snap are needed.
		idx[n] = txIdx
		cells[n] = c
		cur.n.Store(int64(n + 1))
		return
	}

	// Otherwise build a fresh backing with c inserted at i (i == n is an append, so its tail copy is
	// empty; i < n shifts the live tail up). Promote to a btree past the backstop, else publish flat.
	if n+1 > cellLinearMax {
		nidx := make([]int, n+1)
		ncells := make([]*WriteCell[T], n+1)
		insertCells(nidx, ncells, idx, cells, i, n, txIdx, c)
		s.promote(nidx, ncells)
		return
	}
	ncap := growCap(len(idx), n+1)
	nidx := make([]int, ncap)
	ncells := make([]*WriteCell[T], ncap)
	insertCells(nidx, ncells, idx, cells, i, n, txIdx, c)
	s.publish(nidx, ncells, n+1)
}

// insertCells fills nidx/ncells with idx/cells[:n] and c inserted at position i, keeping ascending
// order. i == n appends (the tail copy is empty); i < n shifts the live tail up by one.
func insertCells[T any](nidx []int, ncells []*WriteCell[T], idx []int, cells []*WriteCell[T], i, n, txIdx int, c *WriteCell[T]) {
	copy(nidx, idx[:i])
	copy(ncells, cells[:i])
	nidx[i], ncells[i] = txIdx, c
	copy(nidx[i+1:], idx[i:n])
	copy(ncells[i+1:], cells[i:n])
}

// publish stores a fresh linear snap over backing idx/cells with live length n.
func (s *cellStore[T]) publish(idx []int, cells []*WriteCell[T], n int) {
	ns := &cellSnap[T]{idx: idx, cells: cells}
	ns.n.Store(int64(n))
	s.pub.Store(ns)
}

// growCap doubles the backing capacity (from a small floor), clamped to need and cellLinearMax.
func growCap(old, need int) int {
	return max(min(max(old*2, cellInitCap), cellLinearMax), need)
}

// promote moves the store from the flat slice to a btree once the path grows past cellLinearMax.
// Caller holds the write lock.
func (s *cellStore[T]) promote(idx []int, cells []*WriteCell[T]) {
	tree := &cellTree[T]{}
	for i := range idx {
		tree.m.Set(idx[i], cells[i])
	}
	s.pub.Store(&cellSnap[T]{tree: tree})
}

// reset returns the store to empty so its AccountEntry can back a different address next block.
// The flat backing is kept (length 0, capacity reused); a btree snapshot is dropped. Called at
// block end (both applied and committed), so no reader holds the snapshot and setting the live
// length to zero in place is safe.
func (s *cellStore[T]) reset() {
	cur := s.pub.Load()
	if cur == nil {
		return
	}
	if cur.tree != nil {
		s.pub.Store(nil)
		return
	}
	// Harvest the live cells into the free-list for reuse and nil the backing slots so the dead
	// cells no longer pin memory. Safe: the write side was recycled before this (freeIfDone
	// recycles the write-sets, clearing every VersionedWrite.cell, at the block seam).
	n := int(cur.n.Load())
	for i := range n {
		*cur.cells[i] = WriteCell[T]{}
		s.free = append(s.free, cur.cells[i])
		cur.cells[i] = nil
	}
	cur.n.Store(0)
}
