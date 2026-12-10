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

package ripemd160

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ripemd160"
)

func TestSumMatchesXCrypto(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	data := make([]byte, 1024)
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	for n := range len(data) + 1 {
		h := ripemd160.New()
		h.Write(data[:n])
		want := h.Sum(nil)
		got := Sum(data[:n])
		require.Equal(t, want, got[:], "len %d", n)
	}
}

func TestSumKnownVectors(t *testing.T) {
	for in, want := range map[string]string{
		"":    "9c1185a5c5e9fc54612808977ee8f548b2258d31",
		"abc": "8eb208f7e05d987a9b044a8e98c6b087f15a0bfc",
		"12345678901234567890123456789012345678901234567890123456789012345678901234567890": "9b752e45573d4b39f4dbd3323cab82bf63326bfb",
	} {
		got := Sum([]byte(in))
		require.Equal(t, want, hex.EncodeToString(got[:]), in)
	}
}

func BenchmarkSum(b *testing.B) {
	for _, n := range []int{0, 64, 1024} {
		data := make([]byte, n)
		b.Run(fmt.Sprintf("xcrypto/%d", n), func(b *testing.B) {
			for b.Loop() {
				h := ripemd160.New()
				h.Write(data)
				_ = h.Sum(make([]byte, 12, 32))
			}
		})
		b.Run(fmt.Sprintf("unrolled/%d", n), func(b *testing.B) {
			for b.Loop() {
				_ = Sum(data)
			}
		})
	}
}
