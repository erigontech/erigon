// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package vm

import (
	"sync"

	"github.com/holiman/uint256"
)

const stackLimit = 1024

// Multi-slot helpers guard with a single unsigned compare:
//
//	if uint(st.s.top) > stackLimit-2 // ⇔ st.s.top < 0 || st.s.top > stackLimit-2
//
// One branch covers both bounds (negative ints wrap to huge uints), and the
// prove pass then drops the bounds checks on st.data[st.s.top+k]. Index off the
// st.s.top field directly — a hoisted local (t := st.s.top - 2; st.data[t+1]) gets
// reassociated away from the guarded value and the checks come back.
// Verify: go build -gcflags='-d=ssa/check_bce/debug=1' ./execution/vm/

// Stack is the EVM operand stack: a fixed 1024-slot array indexed by top.
// Helpers return pointers into data so ops mutate slots in place; position
// arguments are depths below the top, with depth 0 the top item.
type Stack struct {
	data *[stackLimit]uint256.Int
	top  int
}

func (st *Stack) push(d uint256.Int) { st.view().push(d) }

func (st *Stack) pushRef() *uint256.Int { return st.view().pushRef() }

func (st *Stack) drop() { st.view().drop() }

func (st *Stack) popCopy() uint256.Int { return st.view().popCopy() }

func (st *Stack) pop() *uint256.Int { return st.view().pop() }

func (st *Stack) pop2() (x, y *uint256.Int) { return st.view().pop2() }

func (st *Stack) pop1Peek1() (x, y *uint256.Int) { return st.view().pop1Peek1() }

func (st *Stack) pop2Peek1() (x, y, z *uint256.Int) { return st.view().pop2Peek1() }

func (st *Stack) pop3() (x, y, z *uint256.Int) { return st.view().pop3() }

func (st *Stack) pop2Uint64() (x, y uint64) { return st.view().pop2Uint64() }

func (st *Stack) exchange(n, m int) { st.view().exchange(n, m) }

func (st *Stack) swap(n int) { st.view().swap(n) }

func (st *Stack) dup(n int) { st.view().dup(n) }

func (st *Stack) peek() *uint256.Int { return st.view().peek() }

func (st *Stack) back2(n, m int) (x, y *uint256.Int) { return st.view().back2(n, m) }

func (st *Stack) back(n int) *uint256.Int { return st.view().back(n) }

func (st *Stack) Reset() {
	st.top = 0
}

func (st *Stack) len() int { return st.view().len() }

// stackView is a Stack with its data pointer copied out, so a loop that holds it in a
// local loads the pointer once instead of on every stack operation.
type stackView struct {
	data *[stackLimit]uint256.Int
	s    *Stack
}

func (st *Stack) view() stackView { return stackView{data: st.data, s: st} }

func (st stackView) push(d uint256.Int) {
	// NOTE push limit (1024) is checked in baseCheck
	st.data[st.s.top] = d
	st.s.top++
}

// pushRef grows the stack by one and returns a pointer to the new top slot so
// the caller can build the value in place instead of constructing a temporary
// and copying it in. The slot holds stale data from a prior use, so the caller
// must fully overwrite it
func (st stackView) pushRef() *uint256.Int {
	ref := &st.data[st.s.top]
	st.s.top++
	return ref
}

// drop discards the top item without reading it.
func (st stackView) drop() {
	st.s.top--
}

func (st stackView) popCopy() uint256.Int {
	st.s.top--
	return st.data[st.s.top]
}

// pop pops the top item and returns a pointer to its slot. The value stays
// valid until the next push/dup/swap or nested call: a callee's stack starts
// at the caller's top, so it writes over the popped slots.
func (st stackView) pop() *uint256.Int {
	st.s.top--
	return &st.data[st.s.top]
}

func (st stackView) pop2() (x, y *uint256.Int) {
	st.s.top -= 2
	if uint(st.s.top) > stackLimit-2 { // Bounds Check Elimination: 1 manual check, or compiler will add 2 checks
		panic("stack index out of range")
	}
	return &st.data[st.s.top+1], &st.data[st.s.top]
}

// pop1Peek1 pops one slot and peeks the next, shaped as popCopy-two-push-one so
// both indices sit on the guarded st.top.
func (st stackView) pop1Peek1() (x, y *uint256.Int) {
	st.s.top -= 2
	if uint(st.s.top) > stackLimit-2 {
		panic("stack index out of range")
	}
	x, y = &st.data[st.s.top+1], &st.data[st.s.top]
	st.s.top++
	return
}

// pop2Peek1 pops two slots and peeks the third, shaped as popCopy-three-push-one
// so all indices sit on the guarded st.top.
func (st stackView) pop2Peek1() (x, y, z *uint256.Int) {
	st.s.top -= 3
	if uint(st.s.top) > stackLimit-3 {
		panic("stack index out of range")
	}
	x, y, z = &st.data[st.s.top+2], &st.data[st.s.top+1], &st.data[st.s.top]
	st.s.top++
	return
}

func (st stackView) pop3() (x, y, z *uint256.Int) {
	st.s.top -= 3
	if uint(st.s.top) > stackLimit-3 {
		panic("stack index out of range")
	}
	return &st.data[st.s.top+2], &st.data[st.s.top+1], &st.data[st.s.top]
}

func (st stackView) pop2Uint64() (x, y uint64) {
	st.s.top -= 2
	if uint(st.s.top) > stackLimit-2 {
		panic("stack index out of range")
	}
	return st.data[st.s.top+1].Uint64(), st.data[st.s.top].Uint64()
}

// exchange swaps the items at depths n and m.
func (st stackView) exchange(n, m int) {
	i, j := st.s.top-n-1, st.s.top-m-1
	if uint(i) >= stackLimit || uint(j) >= stackLimit {
		panic("stack index out of range")
	}
	st.data[i], st.data[j] = st.data[j], st.data[i]
}

func (st stackView) swap(n int) {
	st.exchange(n, 0)
}

// dup copies the item at depth n onto the top.
func (st stackView) dup(n int) {
	i, j := st.s.top-n-1, st.s.top
	if uint(i) >= stackLimit || uint(j) >= stackLimit {
		panic("stack index out of range")
	}
	st.data[j] = st.data[i]
	st.s.top++
}

func (st stackView) peek() *uint256.Int {
	return &st.data[st.s.top-1]
}

// back2 returns the items at depths n and m under one range check.
func (st stackView) back2(n, m int) (x, y *uint256.Int) {
	i, j := st.s.top-n-1, st.s.top-m-1
	if uint(i) >= stackLimit || uint(j) >= stackLimit {
		panic("stack index out of range")
	}
	return &st.data[i], &st.data[j]
}

// back3 returns the items at depths n, m and k under one range check.
func (st stackView) back3(n, m, k int) (x, y, z *uint256.Int) {
	i, j, l := st.s.top-n-1, st.s.top-m-1, st.s.top-k-1
	if uint(i) >= stackLimit || uint(j) >= stackLimit || uint(l) >= stackLimit {
		panic("stack index out of range")
	}
	return &st.data[i], &st.data[j], &st.data[l]
}

// back returns the item at depth n.
func (st stackView) back(n int) *uint256.Int {
	return &st.data[st.s.top-n-1]
}

func (st stackView) len() int {
	return st.s.top
}

// frameStacks holds the operand stacks of an EVM's active frames. A frame is suspended
// while its callee runs, so the callee's stack starts right above the caller's top and
// memory grows with the items the frames hold, not with the call depth.
type frameStacks struct {
	chunks []*stackChunk
	spans  []stackSpan
}

const stackChunkLen = 2 * stackLimit

// maxKeptStackChunks bounds the chunks a pooled frameStacks keeps after its last frame
// ends, so one deep call chain does not keep its memory alive in the pool.
const maxKeptStackChunks = 2

type stackChunk [stackChunkLen]uint256.Int

type stackSpan struct {
	chunk, base int
	stack       *Stack
}

var frameStacksPool = sync.Pool{New: func() any { return new(frameStacks) }}

func (f *frameStacks) push(st *Stack) {
	chunk, base := 0, 0
	if n := len(f.spans); n > 0 {
		caller := f.spans[n-1]
		chunk, base = caller.chunk, caller.base+caller.stack.top
		if base+stackLimit > stackChunkLen {
			chunk, base = chunk+1, 0
		}
	}
	if chunk == len(f.chunks) {
		f.chunks = append(f.chunks, new(stackChunk))
	}
	st.data = (*[stackLimit]uint256.Int)(f.chunks[chunk][base:])
	f.spans = append(f.spans, stackSpan{chunk: chunk, base: base, stack: st})
}

// pop releases the newest frame's stack and reports whether no frame is left.
func (f *frameStacks) pop() bool {
	n := len(f.spans) - 1
	f.spans[n].stack.data = nil
	f.spans[n] = stackSpan{}
	f.spans = f.spans[:n]
	if n == 0 && len(f.chunks) > maxKeptStackChunks {
		clear(f.chunks[maxKeptStackChunks:])
		f.chunks = f.chunks[:maxKeptStackChunks]
	}
	return n == 0
}
