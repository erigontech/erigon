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
	"strings"
	"testing"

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
				// The i/256 term breaks the 256-byte period; the copy offsets are all
				// multiples of 256, so a pure byte(i*k+c) pattern would match the source
				// at the destination and let a no-op Copy pass undetected.
				data[i] = byte(i*7 + 3 + i/256)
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
