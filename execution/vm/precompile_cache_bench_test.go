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

package vm

import (
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type fixedOutputPrecompile struct{ output []byte }

func (p fixedOutputPrecompile) Run([]byte) ([]byte, error) { return p.output, nil }
func (fixedOutputPrecompile) RequiredGas([]byte) uint64    { return 3000 }
func (fixedOutputPrecompile) Name() string                 { return "fixed" }

func BenchmarkPrecompileCacheHit(b *testing.B) {
	for _, tc := range []struct{ name, addr, file string }{
		{"ecrecover", "01", "ecRecover"},
		{"bn254Add", "06", "bn254Add"},
		{"bn254ScalarMul", "07", "bn254ScalarMul"},
		{"bn254Pairing", "08", "bn254Pairing"},
	} {
		tests, err := loadJson(tc.file)
		if err != nil {
			b.Fatal(err)
		}
		c := PrecompiledContractsOsaka[accounts.InternAddress(common.HexToAddress(tc.addr))]
		input := common.Hex2Bytes(tests[len(tests)-1].Input)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.Run(input); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Every call is a miss of an input the cache has not seen, so the table is full after warmup and each call inserts.
func BenchmarkPrecompileCacheInsert(b *testing.B) {
	c := newCachedPrecompile(fixedOutputPrecompile{output: make([]byte, 32)}, wholeInputKey, [21]byte{220})
	input := make([]byte, 128)
	var i uint64
	b.ReportAllocs()
	for b.Loop() {
		i++
		binary.LittleEndian.PutUint64(input, i)
		if _, err := c.Run(input); err != nil {
			b.Fatal(err)
		}
	}
}

// Parallel workers draw inputs from a working set larger than the table holds, so they mix hits,
// misses and inserts.
func BenchmarkPrecompileCacheParallel(b *testing.B) {
	c := newCachedPrecompile(fixedOutputPrecompile{output: make([]byte, 32)}, wholeInputKey, [21]byte{221})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		input := make([]byte, 128)
		var i uint64
		for pb.Next() {
			i = i*6364136223846793005 + 1442695040888963407
			binary.LittleEndian.PutUint64(input, i>>48)
			if _, err := c.Run(input); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
