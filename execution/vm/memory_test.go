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

package vm

import (
	"bytes"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
)

func TestMemoryCopy(t *testing.T) {
	t.Parallel()
	// Test cases from https://eips.ethereum.org/EIPS/eip-5656#test-cases
	for i, tc := range []struct {
		dst, src, len uint64
		pre           string
		want          string
	}{
		{ // MCOPY 0 32 32 - copy 32 bytes from offset 32 to offset 0.
			0, 32, 32,
			"0000000000000000000000000000000000000000000000000000000000000000 000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
			"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f 000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
		},

		{ // MCOPY 0 0 32 - copy 32 bytes from offset 0 to offset 0.
			0, 0, 32,
			"0101010101010101010101010101010101010101010101010101010101010101",
			"0101010101010101010101010101010101010101010101010101010101010101",
		},
		{ // MCOPY 0 1 8 - copy 8 bytes from offset 1 to offset 0 (overlapping).
			0, 1, 8,
			"000102030405060708 000000000000000000000000000000000000000000000000",
			"010203040506070808 000000000000000000000000000000000000000000000000",
		},
		{ // MCOPY 1 0 8 - copy 8 bytes from offset 0 to offset 1 (overlapping).
			1, 0, 8,
			"000102030405060708 000000000000000000000000000000000000000000000000",
			"000001020304050607 000000000000000000000000000000000000000000000000",
		},
		// Tests below are not in the EIP, but maybe should be added
		{ // MCOPY 0xFFFFFFFFFFFF 0xFFFFFFFFFFFF 0 - copy zero bytes from out-of-bounds index(overlapping).
			0xFFFFFFFFFFFF, 0xFFFFFFFFFFFF, 0,
			"11",
			"11",
		},
		{ // MCOPY 0xFFFFFFFFFFFF 0 0 - copy zero bytes from start of mem to out-of-bounds.
			0xFFFFFFFFFFFF, 0, 0,
			"11",
			"11",
		},
		{ // MCOPY 0 0xFFFFFFFFFFFF 0 - copy zero bytes from out-of-bounds to start of mem
			0, 0xFFFFFFFFFFFF, 0,
			"11",
			"11",
		},
	} {
		m := NewMemory()
		// Clean spaces
		data := common.FromHex(strings.ReplaceAll(tc.pre, " ", ""))
		// Set pre
		m.Resize(uint64(len(data)))
		m.Set(0, uint64(len(data)), data)
		// Do the copy
		m.Copy(tc.dst, tc.src, tc.len)
		want := common.FromHex(strings.ReplaceAll(tc.want, " ", ""))
		if have := m.store; !bytes.Equal(want, have) {
			t.Errorf("case %d: want: %#x\nhave: %#x\n", i, want, have)
		}
	}
}

// TestMemoryCopyLarge exercises copyChunked for copies >= memmoveThreshold (1 MiB):
// an overlapping copy to a higher address hits the backward-chunk branch, and a
// copy to a lower address hits the forward chunk loop.
func TestMemoryCopyLarge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		dst, src, len uint64
	}{
		{"overlap higher dst (backward chunks)", 1024, 0, 2 * memmoveThreshold},
		{"overlap lower dst (forward chunks)", 0, 1024, 2 * memmoveThreshold},
		{"non-overlapping (forward chunks)", 3 * memmoveThreshold, 0, 2 * memmoveThreshold},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size := max(tc.dst, tc.src) + tc.len

			data := make([]byte, size)
			for i := range data {
				// A no-op Copy is only caught if the source and destination regions differ
				// before the copy. byte(i*7+3) alone repeats every 256 bytes and the i/256
				// term only every 64 KiB — both divide the 3 MiB non-overlap offset, so that
				// case would pass even if Copy did nothing. The i/65536 term shifts by 48 at
				// a 3 MiB offset (and i/256 by 4 at the 1 KiB offsets), so every region pair
				// here differs.
				data[i] = byte(i*7 + 3 + i/256 + i/65536)
			}

			m := NewMemory()
			m.Resize(size)
			m.Set(0, size, data)

			want := make([]byte, size)
			copy(want, data)
			copy(want[tc.dst:], want[tc.src:tc.src+tc.len])

			m.Copy(tc.dst, tc.src, tc.len)

			if !bytes.Equal(want, m.store) {
				t.Errorf("%s: copy mismatch", tc.name)
			}
		})
	}
}

// TestMemoryResizeZeroesReusedBuffer pins the fast path Resize takes once the
// buffer is warm: a frame must not see the previous frame's bytes.
func TestMemoryResizeZeroesReusedBuffer(t *testing.T) {
	t.Parallel()
	var m Memory
	m.Resize(64)
	for i := range m.store {
		m.store[i] = 0xFF
	}
	m.reset()

	m.Resize(64)
	if want := make([]byte, 64); !bytes.Equal(m.store, want) {
		t.Fatalf("reused buffer not zeroed: %#x", m.store)
	}
}

// TestMemoryGrowsWordByWordOverLentBuffer pins the zeroes of a lent buffer, which comes dirty and with no bytes
// known to be zero, grown one word at a time, as a contract writing past its memory end grows it.
func TestMemoryGrowsWordByWordOverLentBuffer(t *testing.T) {
	t.Parallel()
	m := Memory{store: bytes.Repeat([]byte{0xFF}, memoryPageSize)[:0]}

	word := make([]byte, 32)
	for size := uint64(32); size <= memoryPageSize; size += 32 {
		m.Resize(size)
		if got := m.store[size-32:]; !bytes.Equal(got, word) {
			t.Fatalf("grow to %d: new word %#x", size, got)
		}
		m.store[size-1] = 0xEE
	}
}

func TestMemoryResizeCapacity(t *testing.T) {
	t.Parallel()
	var m Memory
	m.Resize(32)
	if got := cap(m.store); got != memoryPageSize {
		t.Fatalf("cold resize to 32: cap %d, want %d", got, memoryPageSize)
	}

	m.Resize(memoryPageSize + 32)
	if got := cap(m.store); got != 2*memoryPageSize {
		t.Fatalf("grow past one page: cap %d, want %d", got, 2*memoryPageSize)
	}

	// Doubling wins over page alignment here: align-only would give 3 pages.
	m.Resize(2*memoryPageSize + 32)
	if got := cap(m.store); got != 4*memoryPageSize {
		t.Fatalf("grow past two pages: cap %d, want %d", got, 4*memoryPageSize)
	}
}

// TestAllocatedWriteZeroLength pins that writing zero bytes needs no memory at
// any offset, as calcMemSize64 has it, while a non-empty write must fit.
func TestAllocatedWriteZeroLength(t *testing.T) {
	t.Parallel()
	var m Memory
	huge := new(uint256.Int).Lsh(uint256.NewInt(1), 200)
	zero, one, seven := uint256.NewInt(0), uint256.NewInt(1), uint256.NewInt(7)
	if !m.allocatedWrite(seven, zero) || !m.allocatedWrite(huge, zero) {
		t.Fatal("zero bytes at any offset need no memory")
	}
	if m.allocatedWrite(zero, one) || m.allocatedWrite(zero, huge) {
		t.Fatal("a byte does not fit in empty memory")
	}
	m.Resize(32)
	if !m.allocatedWrite(uint256.NewInt(31), one) || m.allocatedWrite(uint256.NewInt(32), one) || m.allocatedWrite(huge, one) {
		t.Fatal("one byte fits only inside the 32 allocated bytes")
	}
	if !m.allocatedWrite(zero, uint256.NewInt(32)) || m.allocatedWrite(one, uint256.NewInt(32)) {
		t.Fatal("32 bytes fit only at offset 0")
	}
}

func memoryCopyTestData(n int) []byte {
	data := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{}).Read(data)
	return data
}

// TestMemoryLargeCopies pins Set and Copy against plain copy for
// lengths around memmoveChunk, including Copy overlaps in both directions.
func TestMemoryLargeCopies(t *testing.T) {
	t.Parallel()
	for _, length := range []int{memmoveChunk - 1, memmoveChunk, memmoveChunk + 1, memmoveThreshold - 1, memmoveThreshold, memmoveThreshold + 3, 3 * memmoveChunk} {
		size := length + 2*memmoveChunk + 16
		src := memoryCopyTestData(length)

		var m Memory
		m.Resize(uint64(size))
		m.Set(3, uint64(length), src)
		want := make([]byte, size)
		copy(want[3:], src)
		if !bytes.Equal(m.store, want) {
			t.Fatalf("Set %d bytes", length)
		}

		initial := memoryCopyTestData(size)
		for _, shift := range []int{1, memmoveChunk + 5, -1, -(memmoveChunk + 5)} {
			dst, from := memmoveChunk+8, memmoveChunk+8+shift
			copy(m.store, initial)
			want = bytes.Clone(initial)
			copy(want[dst:dst+length], want[from:from+length])
			m.Copy(uint64(dst), uint64(from), uint64(length))
			if !bytes.Equal(m.store, want) {
				t.Fatalf("Copy %d bytes, src-dst %d", length, shift)
			}
		}
	}
}

func TestMemorySetAliasedValue(t *testing.T) {
	t.Parallel()
	length := 2*memmoveChunk + 3
	for _, valueSize := range []int{32, length - 1, length, length + 1} {
		for _, shift := range []int{1, memmoveChunk + 1} {
			m := Memory{store: memoryCopyTestData(length + shift)}
			want := bytes.Clone(m.store)
			copy(want[shift:shift+length], want[:valueSize])
			m.Set(uint64(shift), uint64(length), m.store[:valueSize])
			if !bytes.Equal(m.store, want) {
				t.Fatalf("Set %d bytes from %d bytes lower into a %d-byte window", valueSize, shift, length)
			}
		}
	}
}
