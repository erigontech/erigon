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

package cache

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/crypto"
)

func BenchmarkCodeCache_GetByCodeHash_Hit(b *testing.B) {
	c := closeOnCleanup(b, NewCodeCache(64*datasize.MB, 16*datasize.MB))
	code := bytes.Repeat([]byte{0x5b}, 2048) // 2 KiB typical contract size
	codeHash := makeCodeHash(0x11)
	c.PutWithCodeHash(makeAddr(1), code, codeHash, 0)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, ok := c.GetByCodeHash(codeHash)
		if !ok || len(v) == 0 {
			b.Fatal("expected hit")
		}
	}
}

func BenchmarkCodeCache_GetByCodeHash_Miss(b *testing.B) {
	c := closeOnCleanup(b, NewCodeCache(64*datasize.MB, 16*datasize.MB))
	missHash := makeCodeHash(0x22)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.GetByCodeHash(missHash)
	}
}

// BenchmarkCodeCache_Get_AddrLevel_Hit baseline: the existing addr-keyed
// path. Compare against GetByCodeHash to verify the codeHashToCode lookup is at least
// as fast (one map probe vs two: addr→hash then hash→code).
func BenchmarkCodeCache_Get_AddrLevel_Hit(b *testing.B) {
	c := closeOnCleanup(b, NewCodeCache(64*datasize.MB, 16*datasize.MB))
	code := bytes.Repeat([]byte{0x5b}, 2048)
	addr := makeAddr(1)
	c.PutWithCodeHash(addr, code, makeCodeHash(0x33), 0)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, ok := c.Get(addr)
		if !ok || len(v) == 0 {
			b.Fatal("expected hit")
		}
	}
}

// BenchmarkCodeCache_PutWithCodeHashIfAbsent_MaxCode is the EVM read path's fill
// for a cold max-size contract: the cache restarts, untimed, before a codeHash repeats.
func BenchmarkCodeCache_PutWithCodeHashIfAbsent_MaxCode(b *testing.B) {
	codes := make([][]byte, 4096)
	hashes := make([][]byte, len(codes))
	for i := range codes {
		codes[i] = bytes.Repeat([]byte{0x5b}, 24*1024)
		binary.BigEndian.PutUint64(codes[i], uint64(i))
		hashes[i] = crypto.Keccak256(codes[i])
	}
	addr := make([]byte, 20)
	b.SetBytes(24 * 1024)
	var c *CodeCache
	defer func() { c.Close() }()
	for i := 0; b.Loop(); i++ {
		if i%len(codes) == 0 {
			b.StopTimer()
			if c != nil {
				c.Close()
			}
			c = NewCodeCache(64*datasize.MB, 16*datasize.MB)
			b.StartTimer()
		}
		binary.BigEndian.PutUint64(addr[len(addr)-8:], uint64(i))
		c.PutWithCodeHashIfAbsent(addr, codes[i%len(codes)], hashes[i%len(codes)], uint64(i))
	}
}
