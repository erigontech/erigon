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
)

const cellInitCap = 4

// cellSnap is the published state of one account path's cells, ordered by TxIndex ascending. It
// is the cellStore's only representation — the store is just an atomic pointer to it. idx/cells
// are a shared backing array sized to capacity; n is the live length, so the live cells are
// idx[:n]/cells[:n]. Readers load the snap and then its length with no lock.
//
// Appending a higher-txIdx cell writes the next backing slot and then releases n (n.Store): a
// reader that has not yet observed the new n cannot read the slot. Replacing the cell at a live
// txIdx stores into its slot: a reader sees the old cell or the new one, as if it read just before
// or just after the write. Only a middle insert, a delete and growing past capacity publish a
// fresh snap, leaving the one older readers hold untouched.
type cellSnap[T any] struct {
	idx   []int
	cells []atomic.Pointer[WriteCell[T]]
	n     atomic.Int64
}

func (s *cellSnap[T]) length() int {
	if s == nil {
		return 0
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
		return &WriteCell[T]{}
	}
	c := s.free[n-1]
	s.free[n-1] = nil
	s.free = s.free[:n-1]
	return c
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
	n := int(snap.n.Load())
	if i, ok := linearAt(snap.idx[:n], txIdx); ok {
		return snap.cells[i].Load(), true
	}
	return nil, false
}

// Scan walks every cell in ascending index order, calling iter until it returns false.
func (s *cellStore[T]) Scan(iter func(k int, v *WriteCell[T]) bool) {
	snap := s.pub.Load()
	if snap == nil {
		return
	}
	n := int(snap.n.Load())
	for i := range n {
		if !iter(snap.idx[i], snap.cells[i].Load()) {
			return
		}
	}
}

// Descend walks every cell with index <= pivot in descending index order, calling iter until it
// returns false.
func (s *cellStore[T]) Descend(pivot int, iter func(k int, v *WriteCell[T]) bool) {
	snap := s.pub.Load()
	if snap == nil {
		return
	}
	n := int(snap.n.Load())
	for i := linearFloor(snap.idx[:n], pivot); i >= 0; i-- {
		if !iter(snap.idx[i], snap.cells[i].Load()) {
			return
		}
	}
}

// Set inserts or replaces the cell at txIdx. Caller holds the account write lock. When a
// higher-incarnation cell replaces one at the same txIdx the old cell is orphaned (a reader that
// loaded it keeps it), so it is marked superseded — the signal mark() uses to still reject a stale
// mark the old in-place incarnation bump used to catch.
func (s *cellStore[T]) Set(txIdx int, c *WriteCell[T]) {
	cur := s.pub.Load()
	n := cur.length()
	var idx []int
	if cur != nil {
		idx = cur.idx
	}

	i, found := linearAt(idx[:n], txIdx)
	if found {
		if old := cur.cells[i].Load(); c.loadInc() > old.loadInc() {
			old.state.Or(supersededCell)
		}
		cur.cells[i].Store(c)
		return
	}
	if i == n && cur != nil && n < len(idx) {
		idx[n] = txIdx
		cur.cells[n].Store(c)
		cur.n.Store(int64(n + 1))
		return
	}
	// Grow past capacity or insert in the middle: copy into a fresh backing with txIdx at i.
	ncap := max(len(idx), n+1)
	if i == n {
		ncap = max(len(idx)*2, cellInitCap)
	}
	ns := &cellSnap[T]{idx: make([]int, ncap), cells: make([]atomic.Pointer[WriteCell[T]], ncap)}
	copy(ns.idx, idx[:i])
	copy(ns.idx[i+1:], idx[i:n])
	ns.idx[i] = txIdx
	for j := range i {
		ns.cells[j].Store(cur.cells[j].Load())
	}
	ns.cells[i].Store(c)
	for j := i; j < n; j++ {
		ns.cells[j+1].Store(cur.cells[j].Load())
	}
	ns.n.Store(int64(n + 1))
	s.pub.Store(ns)
}

// Delete removes the cell at txIdx if present. Caller holds the account write lock.
func (s *cellStore[T]) Delete(txIdx int) {
	cur := s.pub.Load()
	n := cur.length()
	if n == 0 {
		return
	}
	i, found := linearAt(cur.idx[:n], txIdx)
	if !found {
		return
	}
	ns := &cellSnap[T]{idx: make([]int, n-1), cells: make([]atomic.Pointer[WriteCell[T]], n-1)}
	copy(ns.idx, cur.idx[:i])
	copy(ns.idx[i:], cur.idx[i+1:n])
	for j := range i {
		ns.cells[j].Store(cur.cells[j].Load())
	}
	for j := i + 1; j < n; j++ {
		ns.cells[j-1].Store(cur.cells[j].Load())
	}
	ns.n.Store(int64(n - 1))
	s.pub.Store(ns)
}

// reset returns the store to empty so its AccountEntry can back a different address next block.
// The backing is kept (length 0, capacity reused). Called at block end (both applied and
// committed), so no reader holds the snapshot and setting the live length to zero in place is safe.
func (s *cellStore[T]) reset() {
	cur := s.pub.Load()
	if cur == nil {
		return
	}
	// Harvest the live cells into the free-list for reuse and nil the backing slots so the dead
	// cells no longer pin memory. Safe: the write side was recycled before this (freeIfDone
	// recycles the write-sets, clearing every VersionedWrite.cell, at the block seam).
	n := int(cur.n.Load())
	for i := range n {
		c := cur.cells[i].Swap(nil)
		*c = WriteCell[T]{}
		s.free = append(s.free, c)
	}
	cur.n.Store(0)
}
