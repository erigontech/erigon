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

package v3

import "unsafe"

const (
	slabFirstChunkBytes = 1 << 10
	slabKeptChunks      = 8
)

// slab hands out slices of chunks it keeps across resets. Chunk sizes double, so a slab grows to its high-water
// mark; reset drops chunks past slabKeptChunks, so one large fold does not pin its peak memory.
type slab[T any] struct {
	chunks [][]T
	chunk  int
	used   int
}

func (s *slab[T]) take(n int) []T {
	for s.chunk < len(s.chunks) && s.used+n > len(s.chunks[s.chunk]) {
		s.chunk, s.used = s.chunk+1, 0
	}
	if s.chunk == len(s.chunks) {
		var zero T
		s.chunks = append(s.chunks, make([]T, max(n, (slabFirstChunkBytes<<len(s.chunks))/int(unsafe.Sizeof(zero)))))
	}
	out := s.chunks[s.chunk][s.used : s.used+n : s.used+n]
	s.used += n
	return out
}

func (s *slab[T]) reset() {
	s.chunks = s.chunks[:min(len(s.chunks), slabKeptChunks)]
	for i := range min(s.chunk+1, len(s.chunks)) {
		clear(s.chunks[i])
	}
	clear(s.chunks[len(s.chunks):cap(s.chunks)])
	s.chunk, s.used = 0, 0
}

type arenaPart struct {
	nodes slab[node]
	slots slab[childSlot]
	bytes slab[byte]
	key   []byte
}

// graphArena holds the nodes, paths, child slots and leaves of one graph until reset. When split, storage
// for a path below root child nib comes from parts[nib+1], so fan-out workers, which split the graph by
// root child, never share a part; the root itself is built only outside fan-out. A graph that may fan out
// must be split. A nil arena allocates on the heap.
type graphArena struct {
	parts [17]arenaPart
	split bool
}

func (a *graphArena) part(path []byte) *arenaPart {
	if !a.split || len(path) == 0 {
		return &a.parts[0]
	}
	return &a.parts[path[0]+1]
}

func (a *graphArena) fork(prefix []byte) *node {
	if a == nil {
		return fork(prefix)
	}
	p := a.part(prefix)
	n := &p.nodes.take(1)[0]
	if len(prefix) != 0 {
		n.path = p.bytes.take(len(prefix))
		copy(n.path, prefix)
	}
	n.arena = a
	return n
}

func (a *graphArena) slots(path []byte, n int) []childSlot {
	if a == nil {
		return make([]childSlot, 0, n)
	}
	return a.part(path).slots.take(n)[:0]
}

func (a *graphArena) bytes(path []byte, n int) []byte {
	if a == nil {
		return make([]byte, n)
	}
	return a.part(path).bytes.take(n)
}

func (a *graphArena) nodeKey(plane byte, addrHash, path []byte) []byte {
	if a == nil {
		return NodeKey(plane, addrHash, path, nil)
	}
	p := a.part(path)
	p.key = NodeKey(plane, addrHash, path, p.key[:0])
	return p.key
}

func (a *graphArena) reset() {
	if a == nil {
		return
	}
	for i := range a.parts {
		p := &a.parts[i]
		p.nodes.reset()
		p.slots.reset()
		p.bytes.reset()
	}
}

// foldArenas keeps graph storage across folds: one arena for the account graph and one per storage worker.
type foldArenas struct {
	account graphArena
	storage []*graphArena
}

// spareArenas hands graph storage from one fold to the next. It is not kept on the Trie: a Trie lives for one block.
var spareArenas = make(chan *foldArenas, 1)

func takeArenas() *foldArenas {
	select {
	case f := <-spareArenas:
		return f
	default:
		return new(foldArenas)
	}
}

// release hands f to the next fold; f must be reset and unused.
func (f *foldArenas) release() {
	select {
	case spareArenas <- f:
	default:
	}
}

func (f *foldArenas) accountArena() *graphArena {
	if f == nil {
		return nil
	}
	f.account.split = true
	return &f.account
}

func (f *foldArenas) storageArenas(workers int) []*graphArena {
	if f == nil {
		return make([]*graphArena, workers)
	}
	for len(f.storage) < workers {
		f.storage = append(f.storage, new(graphArena))
	}
	return f.storage[:workers]
}
