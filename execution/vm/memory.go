// Copyright 2015 The go-ethereum Authors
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
	"unsafe"

	"github.com/holiman/uint256"
)

var memoryPool = sync.Pool{
	New: func() any {
		return &Memory{}
	},
}

// Memory implements a simple memory model for the ethereum virtual machine.
type Memory struct {
	store       []byte
	lastGasCost uint64
	zeroed      uint64 // store[len(store):zeroed] holds only zeroes, so growing into it needs no clear
}

// NewMemory returns a new memory model.
func NewMemory() *Memory {
	m := memoryPool.Get().(*Memory)
	m.reset()
	return m
}

// Set sets offset + size to value
func (m *Memory) Set(offset, size uint64, value []byte) {
	// It's possible the offset is greater than 0 and size equals 0. This is because
	// calcMemSize64WithUint (common.go) could potentially return 0 when size is zero (NO-OP)
	if size > 0 {
		// length of store may never be less than offset + size.
		// The store should be resized PRIOR to setting the memory
		if offset+size > uint64(len(m.store)) {
			panic("invalid memory: store empty")
		}
		if min(size, uint64(len(value))) < memmoveThreshold {
			copy(m.store[offset:offset+size], value)
			return
		}
		copyChunked(m.store[offset:offset+size], value)
	}
}

// SetFromData copies src[dataOffset:] into m.store[memOffset:memOffset+size],
// zero-padding if src is shorter than size. This avoids allocating an intermediate
// padded buffer (unlike getData + Set).
func (m *Memory) SetFromData(memOffset, size, dataOffset uint64, data []byte) {
	if size == 0 {
		return
	}
	if memOffset+size > uint64(len(m.store)) {
		panic("invalid memory: store empty")
	}
	dst := m.store[memOffset : memOffset+size]
	dataLen := uint64(len(data))
	if dataOffset >= dataLen {
		// All zeros.
		clear(dst)
		return
	}
	avail := dataLen - dataOffset
	if avail >= size {
		copy(dst, data[dataOffset:dataOffset+size])
	} else {
		copy(dst[:avail], data[dataOffset:dataOffset+avail])
		clear(dst[avail:])
	}
}

// Set32 sets the 32 bytes starting at offset to the value of val, left-padded with zeroes to
// 32 bytes.
func (m *Memory) Set32(offset uint64, val *uint256.Int) {
	// length of store may never be less than offset + size.
	// The store should be resized PRIOR to setting the memory
	if offset+32 > uint64(len(m.store)) {
		panic("invalid memory: store empty")
	}
	// Zero the memory area
	val.PutUint256(m.store[offset:])
}

// memoryPageSize is a growth quantum, not an OS page: 4 KiB is where evmone and
// revm start a frame.
const memoryPageSize = 4 * 1024

// smallMemorySize is the first capacity of a frame that needs at most that much. A deep
// call chain keeps a memory per live frame, so a whole page each costs zeroing and GC.
const smallMemorySize = 1024

// Resize resizes the memory to size. Capacity doubles, falling back to a whole
// memoryPageSize multiple (smallMemorySize for a small first grow) when doubling is
// not enough; plain append walks a ~1.25x ladder instead and pays an allocation per step.
func (m *Memory) Resize(size uint64) {
	currLen := uint64(len(m.store))
	if size <= currLen {
		return
	}

	if uint64(cap(m.store)) >= size {
		if size > m.zeroed {
			clear(m.store[m.zeroed:size])
			m.zeroed = size
		}
		m.store = m.store[:size]
		return
	}

	minCap := alignUpToPage(size)
	if size <= smallMemorySize {
		minCap = smallMemorySize
	}
	store := make([]byte, size, max(uint64(cap(m.store))*2, minCap))
	copy(store, m.store)
	m.store = store
	m.zeroed = uint64(cap(store))
}

func alignUpToPage(n uint64) uint64 {
	return (n + memoryPageSize - 1) &^ uint64(memoryPageSize-1)
}

// reset clears the bytes the frame used, so the next frame grows over zeroes.
func (m *Memory) reset() {
	m.lastGasCost = 0
	clear(m.store)
	m.store = m.store[:0]
}

// GetCopy returns offset + size as a new slice
func (m *Memory) GetCopy(offset, size uint64) (cpy []byte) {
	if size == 0 {
		return nil
	}

	// memory is always resized before being accessed, no need to check bounds
	cpy = make([]byte, size)
	copy(cpy, m.store[offset:offset+size])
	return
}

// GetPtr returns the offset + size
func (m *Memory) GetPtr(offset, size uint64) []byte {
	if size == 0 {
		return nil
	}

	// memory is always resized before being accessed, no need to check bounds
	return m.store[offset : offset+size]
}

// allocated32 reports whether the 32 bytes at off are already allocated, so
// accessing them costs no expansion gas.
func (m *Memory) allocated32(off *uint256.Int) bool {
	return off.IsUint64() && off.Uint64() < uint64(len(m.store)) && uint64(len(m.store))-off.Uint64() >= 32
}

// expand32 grows memory to cover the 32 bytes at off when *gas holds the expansion gas plus reserve, and takes the
// expansion gas from *gas. Otherwise it leaves memory and *gas as they are.
func (m *Memory) expand32(off *uint256.Int, gas *uint64, reserve uint64) bool {
	if !off.IsUint64() || off.Uint64() > maxMemoryGasSize-32 {
		return false
	}
	words := ToWordSize(off.Uint64() + 32)
	fee := totalMemoryGas(words)
	cost := fee - m.lastGasCost
	if cost > *gas || *gas-cost < reserve {
		return false
	}
	m.lastGasCost = fee
	*gas -= cost
	m.Resize(words * 32)
	return true
}

// allocatedCopy reports whether a copy of length bytes between dst and src
// stays in allocated memory, so it costs no expansion gas.
func (m *Memory) allocatedCopy(dst, src, length *uint256.Int) bool {
	n := uint64(len(m.store))
	return dst[1]|dst[2]|dst[3]|src[1]|src[2]|src[3]|length[1]|length[2]|length[3] == 0 &&
		length[0] <= n && max(dst[0], src[0]) <= n-length[0]
}

// allocatedWrite reports whether writing length bytes at off stays in allocated
// memory, so it costs no expansion gas. Zero bytes do at any offset, as
// calcMemSize64 has it.
func (m *Memory) allocatedWrite(off, length *uint256.Int) bool {
	n, l := uint64(len(m.store)), length[0]
	// All ones for a non-empty write, else zero: a branch here spills run's loop registers.
	nonEmpty := -((l | -l) >> 63)
	return length[1]|length[2]|length[3] == 0 && l <= n &&
		(off[1]|off[2]|off[3])&nonEmpty == 0 && off[0]&nonEmpty <= n-l
}

// Len returns the length of the backing slice
func (m *Memory) Len() int {
	return len(m.store)
}

// Data returns the backing slice
func (m *Memory) Data() []byte {
	return m.store
}

// Copy copies data from the src position slice into the dst position.
// The source and destination may overlap.
// OBS: This operation assumes that any necessary memory expansion has already been performed,
// and this method may panic otherwise.
func (m *Memory) Copy(dst, src, len uint64) {
	if len == 0 {
		return
	}
	if len < memmoveThreshold {
		copy(m.store[dst:], m.store[src:src+len])
		return
	}
	copyChunked(m.store[dst:], m.store[src:src+len])
}

// Keep each copy below Go's amd64 non-temporal store threshold.
// https://github.com/golang/go/issues/49058
const (
	memmoveThreshold = 1024 * 1024
	memmoveChunk     = memmoveThreshold / 2
)

func copyChunked(dst, src []byte) {
	n := min(len(dst), len(src))
	// Copy an overlapping range to a higher address from the end to preserve unread bytes.
	if d, s := uintptr(unsafe.Pointer(unsafe.SliceData(dst))), uintptr(unsafe.Pointer(unsafe.SliceData(src))); d > s && d-s < uintptr(n) {
		for n > memmoveChunk {
			start := n - memmoveChunk
			copy(dst[start:n], src[start:n])
			n = start
		}
		copy(dst[:n], src[:n])
		return
	}
	for n > memmoveChunk {
		copy(dst, src[:memmoveChunk])
		dst, src = dst[memmoveChunk:], src[memmoveChunk:]
		n -= memmoveChunk
	}
	copy(dst, src)
}
