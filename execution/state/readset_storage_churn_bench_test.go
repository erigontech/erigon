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
	"encoding/binary"
	"runtime"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types/accounts"
)

// BenchmarkReadSetStorageChurn models the node's dominant executor allocation
// (ReadSet.SetStorage): each "tx" records storage reads over a fresh set of
// addresses, with the read-set recycled between txs. Address churn is what the
// keyed-by-address slot-map keep fails to capture, so a new inner map is made
// per new address every tx.
func BenchmarkReadSetStorageChurn(b *testing.B) {
	const addrsPerTx = 8
	const slotsPerAddr = 4
	const universe = 4096

	addrs := make([]accounts.Address, universe)
	for i := range addrs {
		var a [20]byte
		binary.BigEndian.PutUint64(a[:8], uint64(i+1))
		addrs[i] = accounts.InternAddress(a)
	}
	keys := make([]accounts.StorageKey, slotsPerAddr)
	for i := range keys {
		var k [32]byte
		k[0], k[1] = byte(i), byte(i>>8)
		keys[i] = accounts.InternKey(k)
	}
	var tr VersionedRead[uint256.Int]

	b.ReportAllocs()
	b.ResetTimer()
	rs := AcquireReadSet()
	for i := 0; i < b.N; i++ {
		base := (i * addrsPerTx) % (universe - addrsPerTx)
		for a := range addrsPerTx {
			addr := addrs[base+a]
			for s := range slotsPerAddr {
				rs.SetStorage(addr, keys[s], tr)
			}
		}
		rs.clearForReuse()
	}
	RecycleReadSet(rs)
}

// BenchmarkReadSetFreeListAcrossGC models a block holding one read-set per tx in
// its slots until apply, with a GC between blocks. A sync.Pool would be drained by
// the GC and reallocate the whole batch (and its per-path maps) each block; the
// free-list reuses them, so steady-state allocations are ~zero.
func BenchmarkReadSetFreeListAcrossGC(b *testing.B) {
	const perBlock = 64
	addrs := make([]accounts.Address, 8)
	for i := range addrs {
		var a [20]byte
		a[0], a[1] = byte(i+1), byte(i>>8)
		addrs[i] = accounts.InternAddress(a)
	}
	held := make([]*ReadSet, perBlock)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range held {
			rs := AcquireReadSet()
			for _, a := range addrs {
				rs.SetBalance(a, VersionedRead[uint256.Int]{})
				rs.SetNonce(a, VersionedRead[uint64]{})
				rs.SetCodeHash(a, VersionedRead[accounts.CodeHash]{})
			}
			held[j] = rs
		}
		runtime.GC()
		runtime.GC()
		for j := range held {
			RecycleReadSet(held[j])
			held[j] = nil
		}
	}
}
