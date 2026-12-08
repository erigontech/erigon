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

package txpool

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const (
	gasLimitBenchmarkPending      = 100
	gasLimitBenchmarkBaseFee      = 30_000
	gasLimitBenchmarkQueued       = 6_000
	gasLimitBenchmarkSenders      = gasLimitBenchmarkPending + gasLimitBenchmarkBaseFee + gasLimitBenchmarkQueued
	gasLimitBenchmarkBaseFeeValue = 100
	gasLimitBenchmarkHighFee      = 200
	gasLimitBenchmarkLowFee       = 50
	gasLimitBenchmarkBlockGas     = 60_000_000
	gasLimitBenchmarkChangedGas   = 59_940_000
)

func newGasLimitBenchmarkPool(b *testing.B) *TxPool {
	b.Helper()
	ctx, pool, _, _ := newTestPool(b)

	addresses := make([]common.Address, gasLimitBenchmarkSenders)
	var txns TxnSlots
	for i := range gasLimitBenchmarkSenders {
		binary.BigEndian.PutUint64(addresses[i][12:], uint64(i+1))
		nonce := uint64(0)
		feeCap := uint64(gasLimitBenchmarkHighFee)
		switch {
		case i >= gasLimitBenchmarkPending+gasLimitBenchmarkBaseFee:
			nonce = 1
		case i >= gasLimitBenchmarkPending:
			feeCap = gasLimitBenchmarkLowFee
		}
		txn := newTestTxnSlot(nonce, 0, 10, feeCap, 21_000+uint64(i))
		binary.BigEndian.PutUint64(txn.IDHash[24:], uint64(i+1))
		txns.Append(txn, addresses[i][:], true)
	}
	block := gasLimitGuardBlock(1, gasLimitBenchmarkBlockGas, gasLimitBenchmarkBaseFeeValue, addresses...)
	require.NoError(b, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(b, err)
	require.Len(b, reasons, gasLimitBenchmarkSenders)
	for _, reason := range reasons {
		require.Equal(b, txpoolcfg.Success, reason)
	}
	require.Equal(b, gasLimitBenchmarkPending, pool.pending.Len())
	require.Equal(b, gasLimitBenchmarkBaseFee, pool.baseFee.Len())
	require.Equal(b, gasLimitBenchmarkQueued, pool.queued.Len())
	return pool
}

func BenchmarkOnNewBlockGasLimit(b *testing.B) {
	for _, name := range []string{"change", "same"} {
		b.Run(name, func(b *testing.B) {
			ctx := b.Context()
			pool := newGasLimitBenchmarkPool(b)
			block := newBlockChangeForAccounts(common.Hash{2}, 0)
			block.PendingBlockBaseFee = gasLimitBenchmarkBaseFeeValue
			block.ChangeBatch[0].BlockHeight = 1
			b.ReportAllocs()

			for b.Loop() {
				block.ChangeBatch[0].BlockHeight++
				block.BlockGasLimit = gasLimitBenchmarkBlockGas
				if name == "change" && block.ChangeBatch[0].BlockHeight%2 == 0 {
					block.BlockGasLimit = gasLimitBenchmarkChangedGas
				}
				require.NoError(b, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			}

			require.Equal(b, gasLimitBenchmarkPending, pool.pending.Len())
			require.Equal(b, gasLimitBenchmarkBaseFee, pool.baseFee.Len())
			require.Equal(b, gasLimitBenchmarkQueued, pool.queued.Len())
		})
	}
}
