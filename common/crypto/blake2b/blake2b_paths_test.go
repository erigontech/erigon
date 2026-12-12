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

package blake2b

import (
	"encoding/binary"
	"math/rand"
	"testing"

	upstream "golang.org/x/crypto/blake2b"
)

// sum512 is BLAKE2b-512 of a message of at most one block, computed with F.
func sum512(msg []byte) (out [64]byte) {
	h := iv
	h[0] ^= 0x01010000 ^ 64
	var block [128]byte
	copy(block[:], msg)
	var m [16]uint64
	for i := range m {
		m[i] = binary.LittleEndian.Uint64(block[8*i:])
	}
	F(&h, m, [2]uint64{uint64(len(msg)), 0}, true, 12)
	for i, v := range h {
		binary.LittleEndian.PutUint64(out[8*i:], v)
	}
	return out
}

// Every kernel the CPU supports matches the EIP-152 vectors and upstream BLAKE2b-512.
func TestFEveryKernel(t *testing.T) {
	sse4, avx, avx2 := useSSE4, useAVX, useAVX2
	defer func() { useSSE4, useAVX, useAVX2 = sse4, avx, avx2 }()
	kernels := []struct {
		name            string
		sse4, avx, avx2 bool
	}{{"generic", false, false, false}, {"sse4", sse4, false, false}, {"avx", false, avx, false}, {"avx2", false, false, avx2}}
	msg := make([]byte, 128)
	for i := range msg {
		msg[i] = byte(i*7 + 1)
	}
	for _, k := range kernels {
		if k.name != "generic" && !k.sse4 && !k.avx && !k.avx2 {
			continue // the CPU lacks this kernel
		}
		useSSE4, useAVX, useAVX2 = k.sse4, k.avx, k.avx2
		for i, v := range testVectorsF {
			h := v.hIn
			F(&h, v.m, v.c, v.f, v.rounds)
			if h != v.hOut {
				t.Errorf("%s: vector %d: got %#x, want %#x", k.name, i, h, v.hOut)
			}
		}
		for n := range len(msg) + 1 {
			if got, want := sum512(msg[:n]), upstream.Sum512(msg[:n]); got != want {
				t.Errorf("%s: %d bytes: got %x, want %x", k.name, n, got, want)
			}
		}
		r := rand.New(rand.NewSource(1))
		for _, rounds := range []uint32{0, 1, 9, 10, 11, 12, 13, 64, maxAsmRounds + 1} {
			for _, final := range []bool{false, true} {
				h, m, c, _ := randomF(r)
				var flag uint64
				if final {
					flag = 0xFFFFFFFFFFFFFFFF
				}
				want := h
				fGeneric(&want, &m, c[0], c[1], flag, uint64(rounds))
				got := h
				F(&got, m, c, final, rounds)
				if got != want {
					t.Errorf("%s: rounds=%d final=%v c=%#x: got %#x, want %#x", k.name, rounds, final, c, got, want)
				}
			}
		}
	}
}
