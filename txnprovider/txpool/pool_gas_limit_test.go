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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const (
	gasLimitGuardLow  = 1_000_000
	gasLimitGuardHigh = 1_100_000
	gasLimitGuardBase = 100
)

type gasLimitGuardTxn struct {
	name   string
	nonce  uint64
	gas    uint64
	feeCap uint64
	slot   *TxnSlot
}

func newGasLimitGuardPool(t *testing.T) (*TxPool, []gasLimitGuardTxn) {
	t.Helper()
	ctx := t.Context()
	_, pool, _, _ := newTestPool(t)
	txns := []gasLimitGuardTxn{
		{name: "pending-below-1", gas: 21_000, feeCap: 1_000},
		{name: "pending-below-2", gas: 21_000, feeCap: 2_000},
		{name: "pending-below-3", gas: 21_000, feeCap: 3_000},
		{name: "pending-moved", gas: 1_050_000, feeCap: 10_000},
		{name: "base-fee-below-1", gas: 21_000, feeCap: 10},
		{name: "base-fee-below-2", gas: 21_000, feeCap: 20},
		{name: "base-fee-below-3", gas: 21_000, feeCap: 30},
		{name: "base-fee-moved", gas: 1_050_000, feeCap: 40},
		{name: "queued-below-1", nonce: 1, gas: 21_000, feeCap: 500},
		{name: "queued-below-2", nonce: 1, gas: 21_000, feeCap: 600},
		{name: "queued-below-3", nonce: 1, gas: 21_000, feeCap: 700},
		{name: "queued-moved", nonce: 1, gas: 1_050_000, feeCap: 800},
	}
	addresses := make([]common.Address, len(txns))
	var slots TxnSlots
	for i := range txns {
		addresses[i][19] = byte(i + 1)
		txns[i].slot = newTestTxnSlot(txns[i].nonce, 0, 1, txns[i].feeCap, txns[i].gas)
		txns[i].slot.IDHash[31] = byte(i + 1)
		slots.Append(txns[i].slot, addresses[i][:], true)
	}
	setup := gasLimitGuardBlock(1, gasLimitGuardHigh, gasLimitGuardBase, addresses...)
	require.NoError(t, pool.OnNewBlock(ctx, setup, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Len(t, reasons, len(txns))
	for _, reason := range reasons {
		require.Equal(t, txpoolcfg.Success, reason)
	}
	requireGasLimitGuardState(t, pool, txns, gasLimitGuardHigh, gasLimitGuardBase)
	return pool, txns
}

func gasLimitGuardBlock(height, gasLimit, pendingBaseFee uint64, addrs ...common.Address) *remoteproto.StateChangeBatch {
	block := newBlockChangeForAccounts(common.Hash{byte(height)}, 0, addrs...)
	block.ChangeBatch[0].BlockHeight = height
	block.PendingBlockBaseFee = pendingBaseFee
	block.BlockGasLimit = gasLimit
	return block
}

func requireGasLimitGuardState(t *testing.T, pool *TxPool, txns []gasLimitGuardTxn, gasLimit, pendingBaseFee uint64) {
	t.Helper()
	for _, txn := range txns {
		mt := pool.byHash[string(txn.slot.IDHash[:])]
		require.NotNil(t, mt, txn.name)
		expectedPool := QueuedSubPool
		if txn.nonce == 0 && txn.gas <= gasLimit {
			if txn.feeCap >= pendingBaseFee {
				expectedPool = PendingSubPool
			} else {
				expectedPool = BaseFeeSubPool
			}
		}
		require.Equal(t, expectedPool, mt.currentSubPool, txn.name)
		require.Equal(t, txn.gas <= gasLimit, mt.subPool&NotTooMuchGas != 0, txn.name)
	}
	requireSubPoolHeapsInOrder(t, pool)
}

func requireSubPoolHeapsInOrder(t *testing.T, pool *TxPool) {
	t.Helper()
	checkBestQueue := func(name string, queue *BestQueue) {
		for i, mt := range queue.ms {
			require.Equal(t, i, mt.bestIndex, "%s best index", name)
			if i > 0 {
				require.False(t, queue.Less(i, (i-1)/2), "%s best heap at index %d", name, i)
			}
		}
	}
	checkWorstQueue := func(name string, queue *WorstQueue) {
		for i, mt := range queue.ms {
			require.Equal(t, i, mt.worstIndex, "%s worst index", name)
			if i > 0 {
				require.False(t, queue.Less(i, (i-1)/2), "%s worst heap at index %d", name, i)
			}
		}
	}
	for i, mt := range pool.pending.best.ms {
		require.Equal(t, i, mt.bestIndex, "pending best index")
	}
	checkWorstQueue("pending", pool.pending.worst)
	checkBestQueue("base-fee", pool.baseFee.best)
	checkWorstQueue("base-fee", pool.baseFee.worst)
	checkBestQueue("queued", pool.queued.best)
	checkWorstQueue("queued", pool.queued.worst)
}

func TestOnNewBlockGasLimitChangeKeepsSubPoolPlacement(t *testing.T) {
	for _, test := range []struct {
		name string
		step uint64
	}{
		{name: "base-fee-unchanged"},
		{name: "base-fee-changed", step: 500},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool, txns := newGasLimitGuardPool(t)
			ctx := t.Context()
			baseFee := uint64(gasLimitGuardBase)
			for i, gasLimit := range []uint64{gasLimitGuardLow, gasLimitGuardHigh, gasLimitGuardLow} {
				baseFee += test.step
				height := uint64(i + 2)
				block := gasLimitGuardBlock(height, gasLimit, baseFee)
				require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				requireGasLimitGuardState(t, pool, txns, gasLimit, baseFee)
			}
		})
	}
}

func TestFailedGasLimitBlockKeepsSubPoolHeapsInOrder(t *testing.T) {
	pool, _ := newGasLimitGuardPool(t)
	require.LessOrEqual(t, pool.pending.Worst().TxnSlot.GetGas(), uint64(gasLimitGuardLow))

	readErr := errors.New("account read failed")
	cut := gasLimitGuardBlock(2, gasLimitGuardLow, gasLimitGuardBase)
	_, err := pool.applyBlockUpdate(cut, TxnSlots{}, TxnSlots{}, TxnSlots{}, failingFrameCacheView{err: readErr}, nil, 0)
	require.ErrorIs(t, err, readErr)
	requireSubPoolHeapsInOrder(t, pool)
}
