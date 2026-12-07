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
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/chain"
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
	ctx := b.Context()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	db := temporaltest.NewTestDB(b, datadir.New(b.TempDir()))
	pool, err := New(ctx, make(chan Announcements, 1), mdbxtest.NewTestPoolDB(b), db, txpoolcfg.DefaultConfig,
		kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	require.NoError(b, err)
	pool.started.Store(true)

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
	block := newBlockChangeForAccounts(common.Hash{1}, 0, addresses...)
	block.PendingBlockBaseFee = gasLimitBenchmarkBaseFeeValue
	block.BlockGasLimit = gasLimitBenchmarkBlockGas
	block.ChangeBatch[0].BlockHeight = 1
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
				b.StopTimer()
				block.ChangeBatch[0].BlockHeight++
				block.BlockGasLimit = gasLimitBenchmarkBlockGas
				if name == "change" && block.ChangeBatch[0].BlockHeight%2 == 0 {
					block.BlockGasLimit = gasLimitBenchmarkChangedGas
				}
				b.StartTimer()
				err := pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{})
				b.StopTimer()
				require.NoError(b, err)
				b.StartTimer()
			}

			require.Equal(b, gasLimitBenchmarkPending, pool.pending.Len())
			require.Equal(b, gasLimitBenchmarkBaseFee, pool.baseFee.Len())
			require.Equal(b, gasLimitBenchmarkQueued, pool.queued.Len())
		})
	}
}
