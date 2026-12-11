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

const (
	cellInitCap  = 4
	cellChunkCap = 64
)

// cellChunk is a run of one path's cells, ordered by TxIndex ascending; idx/cells are a backing
// sized to capacity and n is the live length. A published chunk's idx[0] never changes.
//
// Appending a higher-txIdx cell within capacity writes the next slot and then releases n: a reader
// that has not yet observed the new n cannot read the slot. Replacing the cell at a live txIdx
// stores into its slot: a reader sees the old cell or the new one. Any other change builds a new
// chunk, so it copies at most cellChunkCap cells, and publishes a new snap.
type cellChunk[T any] struct {
	idx   []int
	cells []atomic.Pointer[WriteCell[T]]
	n     atomic.Int64
}

func newCellChunk[T any](capacity int) *cellChunk[T] {
	return &cellChunk[T]{idx: make([]int, capacity), cells: make([]atomic.Pointer[WriteCell[T]], capacity)}
}

// cellSnap is the published state of one account path: its chunks, ordered by TxIndex, none empty.
// Readers load it with no lock.
type cellSnap[T any] struct {
	chunks []*cellChunk[T]
}

func (s *cellSnap[T]) length() int {
	if s == nil {
		return 0
	}
	n := 0
	for _, c := range s.chunks {
		n += int(c.n.Load())
	}
	return n
}

// chunkFor returns the position of the last chunk whose first txIdx is <= txIdx, or 0.
func (s *cellSnap[T]) chunkFor(txIdx int) int {
	lo, hi := 0, len(s.chunks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s.chunks[mid].idx[0] <= txIdx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return max(lo-1, 0)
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
	ch := snap.chunks[snap.chunkFor(txIdx)]
	n := int(ch.n.Load())
	if i, ok := linearAt(ch.idx[:n], txIdx); ok {
		return ch.cells[i].Load(), true
	}
	return nil, false
}

// Scan walks every cell in ascending index order, calling iter until it returns false.
func (s *cellStore[T]) Scan(iter func(k int, v *WriteCell[T]) bool) {
	snap := s.pub.Load()
	if snap == nil {
		return
	}
	for _, ch := range snap.chunks {
		n := int(ch.n.Load())
		for i := range n {
			if !iter(ch.idx[i], ch.cells[i].Load()) {
				return
			}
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
	for k := snap.chunkFor(pivot); k >= 0; k-- {
		ch := snap.chunks[k]
		n := int(ch.n.Load())
		for i := linearFloor(ch.idx[:n], pivot); i >= 0; i-- {
			if !iter(ch.idx[i], ch.cells[i].Load()) {
				return
			}
		}
	}
}

// Set inserts or replaces the cell at txIdx. Caller holds the account write lock. When a
// higher-incarnation cell replaces one at the same txIdx the old cell is orphaned (a reader that
// loaded it keeps it), so it is marked superseded — the signal mark() uses to still reject a stale
// mark the old in-place incarnation bump used to catch.
func (s *cellStore[T]) Set(txIdx int, c *WriteCell[T]) {
	cur := s.pub.Load()
	if cur == nil {
		ch := newCellChunk[T](cellInitCap)
		ch.idx[0] = txIdx
		ch.cells[0].Store(c)
		ch.n.Store(1)
		s.pub.Store(&cellSnap[T]{chunks: []*cellChunk[T]{ch}})
		return
	}
	k := cur.chunkFor(txIdx)
	ch := cur.chunks[k]
	n := int(ch.n.Load())
	i, found := linearAt(ch.idx[:n], txIdx)
	if found {
		if old := ch.cells[i].Load(); c.loadInc() > old.loadInc() {
			old.state.Or(supersededCell)
		}
		ch.cells[i].Store(c)
		return
	}
	if i == n && n < len(ch.idx) {
		ch.idx[n] = txIdx
		ch.cells[n].Store(c)
		ch.n.Store(int64(n + 1))
		return
	}
	if i == n && n == cellChunkCap {
		// A full chunk: start the next one.
		nc := newCellChunk[T](cellInitCap)
		nc.idx[0] = txIdx
		nc.cells[0].Store(c)
		nc.n.Store(1)
		s.replaceChunks(cur, k+1, k+1, nc)
		return
	}
	// Grow or insert in the middle: rebuild this chunk with txIdx at i, split in two when too long.
	cells := make([]*WriteCell[T], 0, n+1)
	idx := make([]int, 0, n+1)
	for j := range n {
		if j == i {
			idx, cells = append(idx, txIdx), append(cells, c)
		}
		idx, cells = append(idx, ch.idx[j]), append(cells, ch.cells[j].Load())
	}
	if i == n {
		idx, cells = append(idx, txIdx), append(cells, c)
	}
	if len(idx) <= cellChunkCap {
		s.replaceChunks(cur, k, k+1, chunkOf(idx, cells, min(max(len(ch.idx)*2, len(idx)), cellChunkCap)))
		return
	}
	h := len(idx) / 2
	s.replaceChunks(cur, k, k+1, chunkOf(idx[:h], cells[:h], cellChunkCap), chunkOf(idx[h:], cells[h:], cellChunkCap))
}

func chunkOf[T any](idx []int, cells []*WriteCell[T], capacity int) *cellChunk[T] {
	ch := newCellChunk[T](capacity)
	copy(ch.idx, idx)
	for j, c := range cells {
		ch.cells[j].Store(c)
	}
	ch.n.Store(int64(len(idx)))
	return ch
}

// replaceChunks publishes a snap with cur.chunks[from:to] replaced by repl.
func (s *cellStore[T]) replaceChunks(cur *cellSnap[T], from, to int, repl ...*cellChunk[T]) {
	chunks := make([]*cellChunk[T], 0, len(cur.chunks)-(to-from)+len(repl))
	chunks = append(chunks, cur.chunks[:from]...)
	chunks = append(chunks, repl...)
	chunks = append(chunks, cur.chunks[to:]...)
	s.pub.Store(&cellSnap[T]{chunks: chunks})
}

// Delete removes the cell at txIdx if present. Caller holds the account write lock.
func (s *cellStore[T]) Delete(txIdx int) {
	cur := s.pub.Load()
	if cur == nil {
		return
	}
	k := cur.chunkFor(txIdx)
	ch := cur.chunks[k]
	n := int(ch.n.Load())
	i, found := linearAt(ch.idx[:n], txIdx)
	if !found {
		return
	}
	if n == 1 {
		if len(cur.chunks) == 1 {
			s.pub.Store(nil)
			return
		}
		s.replaceChunks(cur, k, k+1)
		return
	}
	idx := make([]int, 0, n-1)
	cells := make([]*WriteCell[T], 0, n-1)
	for j := range n {
		if j != i {
			idx, cells = append(idx, ch.idx[j]), append(cells, ch.cells[j].Load())
		}
	}
	s.replaceChunks(cur, k, k+1, chunkOf(idx, cells, len(ch.idx)))
}

// reset returns the store to empty so its AccountEntry can back a different address next block.
// The first chunk is kept for reuse (length 0, so the snap is empty until the next Set). Called at block end (both applied and committed),
// so no reader holds the snapshot and changing it in place is safe.
func (s *cellStore[T]) reset() {
	cur := s.pub.Load()
	if cur == nil {
		return
	}
	// Harvest the live cells into the free-list for reuse and nil the backing slots so the dead
	// cells no longer pin memory. Safe: the write side was recycled before this (freeIfDone
	// recycles the write-sets, clearing every VersionedWrite.cell, at the block seam).
	for _, ch := range cur.chunks {
		n := int(ch.n.Load())
		for i := range n {
			c := ch.cells[i].Swap(nil)
			*c = WriteCell[T]{}
			s.free = append(s.free, c)
		}
		ch.n.Store(0)
	}
	clear(cur.chunks[1:])
	cur.chunks = cur.chunks[:1]
}
