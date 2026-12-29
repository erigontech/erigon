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

package state

import (
	"math/rand/v2"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func readOnlyBuilder(addrs []accounts.Address) *BlockAccessListBuilder {
	b := NewBlockAccessListBuilder()
	for _, a := range addrs {
		ensureAccountState(b.ac, a).updateReadBalance(*uint256.NewInt(1))
	}
	return b
}

func BenchmarkBlockAccessListValidate(b *testing.B) {
	r := rand.New(rand.NewPCG(1, 2))
	addrs := make([]accounts.Address, 48951)
	for i := range addrs {
		var a common.Address
		for j := range a {
			a[j] = byte(r.Uint32())
		}
		addrs[i] = accounts.InternAddress(a)
	}
	want := readOnlyBuilder(addrs).Build()
	wantHash := want.Hash()
	b.Run("build-hash", func(b *testing.B) {
		for b.Loop() {
			b.StopTimer()
			bb := readOnlyBuilder(addrs)
			b.StartTimer()
			if bb.Build().Hash() != wantHash {
				b.Fatal("mismatch")
			}
		}
	})
	b.Run("matches", func(b *testing.B) {
		for b.Loop() {
			b.StopTimer()
			bb := readOnlyBuilder(addrs)
			b.StartTimer()
			if !bb.Matches(want) {
				b.Fatal("mismatch")
			}
		}
	})
}

func BenchmarkBALFields(b *testing.B) {
	for _, tc := range []struct {
		name string
		n    int
	}{
		{"one", 1},
		{"many", 512},
		{"reads", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			addrs := make([]accounts.Address, 512)
			for i := range addrs {
				addrs[i] = accounts.InternAddress(common.Address{18: byte(i >> 8), 19: byte(i)})
			}
			writes := make([]WriteSet, 512)
			for i := range writes {
				a := addrs[i/max(tc.n, 1)]
				h := WriteHeader{Address: a, Version: Version{TxIndex: i}}
				writes[i].SetNonce(a, &VersionedWrite[uint64]{WriteHeader: h, Val: uint64(i + 1)})
				writes[i].SetBalance(a, &VersionedWrite[uint256.Int]{WriteHeader: h, Val: uint256.Int{uint64(i + 2)}})
			}
			b.ReportAllocs()
			for b.Loop() {
				if tc.n == 0 {
					if len(readOnlyBuilder(addrs).Build()) != len(addrs) {
						b.Fatal("missing reads")
					}
					continue
				}
				builder := NewBlockAccessListBuilder()
				builder.Add(-1, ReadSet{}, nil)
				for i := range writes {
					builder.Add(i, ReadSet{}, &writes[i])
				}
				bal := builder.Build()
				if len(bal) != len(writes)/tc.n || len(bal[0].NonceChanges) != tc.n || len(bal[0].BalanceChanges) != tc.n {
					b.Fatal("missing changes")
				}
			}
		})
	}
}

func BenchmarkBALMixed(b *testing.B) {
	addrs := make([]accounts.Address, 512)
	for i := range addrs {
		addrs[i] = accounts.InternAddress(common.Address{18: byte(i >> 8), 19: byte(i)})
	}
	writes := make([]WriteSet, 128)
	for i := range writes {
		ver := Version{TxIndex: i}
		sender := addrs[i+1]
		h := WriteHeader{Address: sender, Version: ver}
		writes[i].SetNonce(sender, &VersionedWrite[uint64]{WriteHeader: h, Val: 1})
		writes[i].SetBalance(sender, &VersionedWrite[uint256.Int]{WriteHeader: h})
		h.Address = addrs[0]
		writes[i].SetBalance(addrs[0], &VersionedWrite[uint256.Int]{WriteHeader: h, Val: uint256.Int{uint64(i + 2)}})
	}
	b.ReportAllocs()
	for b.Loop() {
		builder := readOnlyBuilder(addrs)
		builder.Add(-1, ReadSet{}, nil)
		for i := range writes {
			builder.Add(i, ReadSet{}, &writes[i])
		}
		bal := builder.Build()
		if len(bal) != len(addrs) || len(bal[0].BalanceChanges) != len(writes) {
			b.Fatal("missing changes")
		}
		for i := range writes {
			sender := &bal[i+1]
			if len(sender.BalanceChanges) != 1 || len(sender.NonceChanges) != 1 {
				b.Fatal("missing sender changes")
			}
		}
	}
}
