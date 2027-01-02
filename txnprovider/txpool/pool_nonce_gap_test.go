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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func announceTestBlock(t *testing.T, pool *TxPool, height, gasLimit uint64, accounts ...common.Address) {
	t.Helper()
	block := newBlockChangeForAccounts(common.Hash{byte(height)}, 0, accounts...)
	block.ChangeBatch[0].BlockHeight = height
	block.BlockGasLimit = gasLimit
	require.NoError(t, pool.OnNewBlock(t.Context(), block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
}

func addTestTxn(t *testing.T, pool *TxPool, sender common.Address, id byte, txn *TxnSlot) *metaTxn {
	t.Helper()
	txn.IDHash[0] = id
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	return pool.byHash[string(txn.IDHash[:])]
}

func TestQueuedSuccessorStaysQueuedAfterPendingOverflow(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	sender, rival := common.Address{1}, common.Address{2}
	announceTestBlock(t, pool, 1, 1_000_000, sender, rival)
	predecessor := addTestTxn(t, pool, sender, 1, newTestTxnSlot(0, 0, 1, 100, 21_000))
	successor := addTestTxn(t, pool, sender, 2, newTestTxnSlot(1, 0, 1, 100, 900_000))
	require.Equal(t, PendingSubPool, successor.currentSubPool)

	announceTestBlock(t, pool, 2, 500_000)
	announceTestBlock(t, pool, 3, 500_000)
	require.Equal(t, PendingSubPool, predecessor.currentSubPool)
	require.Equal(t, QueuedSubPool, successor.currentSubPool)

	pool.pending.limit = 1
	addTestTxn(t, pool, rival, 3, newTestTxnSlot(0, 0, 50, 200, 21_000))
	require.Equal(t, txpoolcfg.PendingPoolOverflow, predecessor.discardReason)
	pool.pending.limit = 10

	announceTestBlock(t, pool, 4, 1_000_000)
	require.Equal(t, QueuedSubPool, successor.currentSubPool, "nonce 1 follows a nonce gap")
}

func TestPendingSuccessorIsQueuedAfterQueuedOverflow(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	sender := common.Address{1}
	announceTestBlock(t, pool, 1, 1_000_000, sender)
	predecessor := addTestTxn(t, pool, sender, 1, newTestTxnSlot(0, 0, 1, 100, 900_000))
	successor := addTestTxn(t, pool, sender, 2, newTestTxnSlot(1, 0, 1, 100, 21_000))

	announceTestBlock(t, pool, 2, 500_000, sender)
	require.Equal(t, QueuedSubPool, predecessor.currentSubPool)
	require.Equal(t, PendingSubPool, successor.currentSubPool)

	pool.queued.limit = 0
	announceTestBlock(t, pool, 3, 500_000)
	require.Equal(t, txpoolcfg.QueuedPoolOverflow, predecessor.discardReason)
	pool.queued.limit = 10

	announceTestBlock(t, pool, 4, 500_000)
	require.Equal(t, QueuedSubPool, successor.currentSubPool, "nonce 1 follows a nonce gap")
}

func TestPendingSuccessorIsQueuedAfterSelectionDrop(t *testing.T) {
	pool, ctx := newGetBlobsTestPool(t, 1)
	sender := common.Address{1}
	addTestBlobTxn(t, pool, ctx, sender[0], 0)
	successor := addTestTxn(t, pool, sender, 0xff, newTestTxnSlot(1, 0, 300_000, 300_000, 21_000))
	announceTestBlock(t, pool, 1, 30_000_000)
	require.Equal(t, PendingSubPool, successor.currentSubPool)

	pool.osakaTime = new(uint64)
	bestOf(t, pool)
	require.Nil(t, pool.all.get(successor.TxnSlot.SenderID, 0))

	announceTestBlock(t, pool, 2, 30_000_000)
	require.Equal(t, QueuedSubPool, successor.currentSubPool, "nonce 1 follows a nonce gap")
}

func TestDormantSuccessorIsSweptAfterQueuedOverflow(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	sender := common.Address{1}
	announceTestBlock(t, pool, 1, 1_000_000, sender)
	addTestTxn(t, pool, sender, 1, newTestTxnSlot(0, 0, 1, 100, 900_000))
	successor := addTestTxn(t, pool, sender, 2, newTestTxnSlot(1, 0, 1, 100, 21_000))
	pool.sweepDormantQueued(t.Context(), 10_000_000, log.New())
	announceTestBlock(t, pool, 2, 500_000)
	pool.queued.limit = 0
	announceTestBlock(t, pool, 3, 500_000)
	pool.queued.limit = 10
	announceTestBlock(t, pool, 4, 500_000)
	require.Equal(t, QueuedSubPool, successor.currentSubPool)

	pool.sweepDormantQueued(t.Context(), 10_000_001, log.New())
	require.Equal(t, QueuedSubPool, successor.currentSubPool, "the grace period starts in the queued sub-pool")
	pool.sweepDormantQueued(t.Context(), 20_000_000, log.New())
	require.Equal(t, txpoolcfg.QueuedDormant, successor.discardReason)
}

func TestDormantTxnIsSweptAfterItsQueuedSuccessor(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	sender := common.Address{1}
	announceTestBlock(t, pool, 1, 1_000_000, sender)
	first := addTestTxn(t, pool, sender, 1, newTestTxnSlot(0, 0, 1, 100, 900_000))
	gapped := addTestTxn(t, pool, sender, 2, newTestTxnSlot(2, 0, 1, 100, 21_000))
	pool.sweepDormantQueued(t.Context(), 10_000_000, log.New())
	require.Equal(t, txpoolcfg.QueuedDormant, gapped.discardReason)
	require.Equal(t, PendingSubPool, first.currentSubPool)

	announceTestBlock(t, pool, 2, 500_000)
	announceTestBlock(t, pool, 3, 500_000)
	require.Equal(t, QueuedSubPool, first.currentSubPool)
	pool.sweepDormantQueued(t.Context(), 10_000_001, log.New())
	require.Equal(t, QueuedSubPool, first.currentSubPool, "the grace period starts again")
	pool.sweepDormantQueued(t.Context(), 20_000_000, log.New())
	require.Equal(t, txpoolcfg.QueuedDormant, first.discardReason)
}

func TestSweepForgetsSendersWithoutTxns(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	pool.senderLastActivity[7] = 1
	pool.sweepDormantQueued(t.Context(), 1, log.New())
	require.Empty(t, pool.senderLastActivity)
}
