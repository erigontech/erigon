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

package types

import (
	"fmt"
	"math/big"
	"testing"

	"github.com/erigontech/erigon/common"
)

func BenchmarkLegacySmallList(b *testing.B) {
	for b.Loop() {
		legacyDeriveSha(smallTxList)
	}
}

func BenchmarkCurrentSmallList(b *testing.B) {
	for b.Loop() {
		DeriveSha(smallTxList)
	}
}

func BenchmarkLegacyLargeList(b *testing.B) {
	for b.Loop() {
		legacyDeriveSha(largeTxList)
	}
}

func BenchmarkCurrentLargeList(b *testing.B) {
	for b.Loop() {
		DeriveSha(largeTxList)
	}
}

func BenchmarkRlpHashHeader(b *testing.B) {
	for b.Loop() {
		RlpHash(benchHeader)
	}
}

func BenchmarkDeriveShaReceipts(b *testing.B) {
	contract, transfer := common.HexToAddress("0xcc"), common.HexToHash("0xddf252ad")
	for _, shape := range []struct{ receipts, logs int }{{200, 3}, {7, 5000}} {
		receipts := make(Receipts, shape.receipts)
		for r := range receipts {
			receipts[r] = &Receipt{Type: DynamicFeeTxType, Status: ReceiptStatusSuccessful, CumulativeGasUsed: uint64(r) * 50_000}
			for i := range shape.logs {
				receipts[r].Logs = append(receipts[r].Logs, &Log{Address: contract, Topics: []common.Hash{transfer, common.BigToHash(big.NewInt(int64(i))), common.BigToHash(big.NewInt(int64(r)))}, Data: make([]byte, 32)})
			}
		}
		b.Run(fmt.Sprintf("%dx%dlogs", shape.receipts, shape.logs), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				DeriveSha(receipts)
			}
		})
	}
}
