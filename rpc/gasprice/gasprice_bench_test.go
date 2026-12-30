// Copyright 2020 The go-ethereum Authors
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

package gasprice_test

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/gasprice"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/jsonrpc"
)

type countedSenderTx struct {
	types.Transaction
	calls *int
}

func (tx countedSenderTx) GetSender() (accounts.Address, bool) {
	*tx.calls++
	return tx.Transaction.GetSender()
}

func BenchmarkSuggestTipCapBlock(b *testing.B) {
	for _, order := range tipOrders {
		b.Run(order, func(b *testing.B) {
			backend := tipSampleChain(order)
			cache := jsonrpc.NewGasPriceCache()
			oracle := gasprice.NewOracle(backend, gaspricecfg.Config{Blocks: 1, Percentile: 50}, cache, nil, log.New())
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				cache.SetLatest(common.Hash{}, nil)
				if _, err := oracle.SuggestTipCap(ctx); err != nil {
					b.Fatal(err)
				}
			}
			calls := 0
			txs := backend.blocks[1].Transactions()
			for i, tx := range txs {
				txs[i] = countedSenderTx{tx, &calls}
			}
			cache.SetLatest(common.Hash{}, nil)
			tip, err := oracle.SuggestTipCap(ctx)
			require.NoError(b, err)
			require.Equal(b, uint256.NewInt(3), tip)
			b.ReportMetric(float64(calls), "senders/op")
		})
	}
}

func BenchmarkHeapPercentile_N20(b *testing.B) {
	testData := make([][]*uint256.Int, iterations)
	for i := range iterations {
		testData[i] = generateUint256Slice(sliceSizeSmall)
	}

	for b.Loop() {
		for j := range iterations {
			values := copyUint256Slice(testData[j])
			_ = heapPercentile(values, percentile)
		}
	}
}

func BenchmarkKthPercentile_N20(b *testing.B) {
	testData := make([][]*uint256.Int, iterations)
	for i := range iterations {
		testData[i] = generateUint256Slice(sliceSizeSmall)
	}

	for b.Loop() {
		for j := range iterations {
			values := copyUint256Slice(testData[j])
			index := (len(values) - 1) * percentile / 100
			_ = findKthUint256(values, index)
		}
	}
}

func BenchmarkHeapPercentile(b *testing.B) {
	testData := generateUint256Slice(sliceSizeLarge)

	for b.Loop() {
		values := copyUint256Slice(testData)
		_ = heapPercentile(values, percentile)
	}
}

func BenchmarkKthPercentile(b *testing.B) {
	testData := generateUint256Slice(sliceSizeLarge)

	for b.Loop() {
		values := copyUint256Slice(testData)
		index := (len(values) - 1) * percentile / 100
		_ = findKthUint256(values, index)
	}
}
