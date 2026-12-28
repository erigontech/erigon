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

package types

import (
	"encoding/binary"
	"math/big"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func BenchmarkBloom9(b *testing.B) {
	test := []byte("testestestest")
	for b.Loop() {
		Bloom9(test)
	}
}

func BenchmarkBloom9Lookup(b *testing.B) {
	toTest := []byte("testtest")
	bloom := new(Bloom)
	for b.Loop() {
		bloom.Test(toTest)
	}
}

func BenchmarkCreateBloom(b *testing.B) {
	one, _ := uint256.FromBig(big.NewInt(1))
	two, _ := uint256.FromBig(big.NewInt(2))

	txs := Transactions{
		NewContractCreation(1, one, 1, one, nil),
		NewTransaction(2, common.HexToAddress("0x2"), two, 2, two, nil),
	}
	postState := common.Hash{2}
	rSmall := Receipts{
		&Receipt{
			Status:            ReceiptStatusFailed,
			CumulativeGasUsed: 1,
			Logs: []*Log{
				{Address: common.BytesToAddress([]byte{0x11})},
				{Address: common.BytesToAddress([]byte{0x01, 0x11})},
			},
			TxHash:          txs[0].Hash(),
			ContractAddress: common.BytesToAddress([]byte{0x01, 0x11, 0x11}),
			GasUsed:         1,
		},
		&Receipt{
			PostState:         postState[:],
			CumulativeGasUsed: 3,
			Logs: []*Log{
				{Address: common.BytesToAddress([]byte{0x22})},
				{Address: common.BytesToAddress([]byte{0x02, 0x22})},
			},
			TxHash:          txs[1].Hash(),
			ContractAddress: common.BytesToAddress([]byte{0x02, 0x22, 0x22}),
			GasUsed:         2,
		},
	}

	rLarge := make(Receipts, 200)
	// Fill it with 200 receipts x 2 logs
	for i := 0; i < 200; i += 2 {
		copy(rLarge[i:], rSmall)
	}
	rLargeWithBloom := make(Receipts, len(rLarge))
	for i, receipt := range rLarge {
		cpy := &Receipt{Logs: receipt.Logs}
		cpy.Bloom = CreateBloom(Receipts{cpy})
		rLargeWithBloom[i] = cpy
	}
	b.Run("small", func(b *testing.B) {
		b.ReportAllocs()
		var bl Bloom
		for b.Loop() {
			bl = CreateBloom(rSmall)
		}
		b.StopTimer()
		exp := common.HexToHash("c384c56ece49458a427c67b90fefe979ebf7104795be65dc398b280f24104949")
		got := crypto.Keccak256Hash(bl.Bytes())
		if got != exp {
			b.Errorf("Got %x, exp %x", got, exp)
		}
	})
	b.Run("large", func(b *testing.B) {
		b.ReportAllocs()
		var bl Bloom
		for b.Loop() {
			bl = CreateBloom(rLarge)
		}
		b.StopTimer()
		exp := common.HexToHash("c384c56ece49458a427c67b90fefe979ebf7104795be65dc398b280f24104949")
		got := crypto.Keccak256Hash(bl.Bytes())
		if got != exp {
			b.Errorf("Got %x, exp %x", got, exp)
		}
	})
	contract, transfer := common.HexToAddress("0xcc"), common.HexToHash("0xddf252ad")
	rErc20 := Receipts{&Receipt{}}
	for i := range 5000 {
		rErc20[0].Logs = append(rErc20[0].Logs, &Log{Address: contract, Topics: []common.Hash{transfer, common.BigToHash(big.NewInt(int64(i))), common.BigToHash(big.NewInt(int64(i + 1)))}})
	}
	b.Run("erc20-transfers", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			CreateBloom(rErc20)
		}
	})
	b.Run("erc20-transfers-cold", func(b *testing.B) {
		// 64 blocks of distinct transfers: more inputs than the keccak cache holds, so most hashes miss it.
		cold := make([]Receipts, 64)
		for c := range cold {
			cold[c] = Receipts{&Receipt{}}
			for i := range 5000 {
				from, to := int64(c*10_000+2*i), int64(c*10_000+2*i+1)
				cold[c][0].Logs = append(cold[c][0].Logs, &Log{Address: contract, Topics: []common.Hash{transfer, common.BigToHash(big.NewInt(from)), common.BigToHash(big.NewInt(to))}})
			}
		}
		b.ReportAllocs()
		c := 0
		for b.Loop() {
			CreateBloom(cold[c%len(cold)])
			c++
		}
	})
	b.Run("large/or-receipt-blooms", func(b *testing.B) {
		b.ReportAllocs()
		var bl Bloom
		for b.Loop() {
			bl = Bloom{}
			for _, receipt := range rLargeWithBloom {
				bl.Or(&receipt.Bloom)
			}
		}
		b.StopTimer()
		exp := common.HexToHash("c384c56ece49458a427c67b90fefe979ebf7104795be65dc398b280f24104949")
		got := crypto.Keccak256Hash(bl.Bytes())
		if got != exp {
			b.Errorf("Got %x, exp %x", got, exp)
		}
	})
}

func BenchmarkBloomHashing(b *testing.B) {
	for _, fresh := range []bool{false, true} {
		name := "repeated"
		if fresh {
			name = "fresh"
		}
		b.Run(name, func(b *testing.B) {
			var bloom Bloom
			var key [32]byte
			var counter uint64
			b.ReportAllocs()
			for b.Loop() {
				if fresh {
					counter++
					binary.BigEndian.PutUint64(key[:8], counter)
				}
				bloom.Add(key[:])
			}
		})
	}
}
