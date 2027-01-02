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
	"context"
	"math"
	"testing"

	"github.com/holiman/uint256"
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

func TestNewSubPoolLimits(t *testing.T) {
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

	for _, tc := range []struct {
		name                     string
		pending, baseFee, queued int
		wantErr                  bool
	}{
		{name: "negative pending", pending: -1, baseFee: 1, queued: 1, wantErr: true},
		{name: "negative base fee", pending: 1, baseFee: -1, queued: 1, wantErr: true},
		{name: "negative queued", pending: 1, baseFee: 1, queued: -1, wantErr: true},
		{name: "zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := txpoolcfg.DefaultConfig
			cfg.PendingSubPoolLimit, cfg.BaseFeeSubPoolLimit, cfg.QueuedSubPoolLimit = tc.pending, tc.baseFee, tc.queued

			_, err := New(t.Context(), make(chan Announcements, 1), mdbxtest.NewTestPoolDB(t), coreDB, cfg,
				kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
			if tc.wantErr {
				require.ErrorContains(t, err, "must not be negative")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestEnforceTotalCapacityLimits(t *testing.T) {
	d := txpoolcfg.DefaultConfig

	for _, tc := range []struct {
		name                     string
		pending, baseFee, queued int
		wantKept                 bool
	}{
		{name: "max pending", pending: math.MaxInt, baseFee: d.BaseFeeSubPoolLimit, queued: d.QueuedSubPoolLimit, wantKept: true},
		{name: "max base fee", pending: d.PendingSubPoolLimit, baseFee: math.MaxInt, queued: d.QueuedSubPoolLimit, wantKept: true},
		{name: "max queued", pending: d.PendingSubPoolLimit, baseFee: d.BaseFeeSubPoolLimit, queued: math.MaxInt, wantKept: true},
		{name: "max pending and base fee", pending: math.MaxInt, baseFee: math.MaxInt, wantKept: true},
		{name: "zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := keyedFramePoolEnv(t)
			frame := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(frame, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			pool.lock.Lock()
			defer pool.lock.Unlock()
			pool.parkFrameLocked(pool.byHash[string(frame.IDHash[:])], "test")
			pool.pending.limit, pool.baseFee.limit, pool.queued.limit = tc.pending, tc.baseFee, tc.queued
			pool.enforceTotalCapacity(0)

			_, kept := pool.byHash[string(frame.IDHash[:])]
			require.Equal(t, tc.wantKept, kept)
		})
	}
}

func TestBaseFeeOverflowEvictsLowestFeeCap(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	senders := []common.Address{{1}, {2}, {3}, {4}}
	pool.baseFee.limit = 2

	for i, tc := range []struct {
		feeCap uint64
		want   txpoolcfg.DiscardReason
		kept   []uint64
	}{
		{feeCap: 10, want: txpoolcfg.Success, kept: []uint64{10}},
		{feeCap: 20, want: txpoolcfg.Success, kept: []uint64{20, 10}},
		{feeCap: 90, want: txpoolcfg.Success, kept: []uint64{90, 20}},
		{feeCap: 5, want: txpoolcfg.BaseFeePoolOverflow, kept: []uint64{90, 20}},
	} {
		announceBaseFee(t, pool, uint64(i+1), 100, senders...)
		txn := newTestTxnSlot(0, 0, 1, tc.feeCap, 21_000)
		txn.IDHash[0] = byte(i + 1)
		require.Equal(t, []txpoolcfg.DiscardReason{tc.want}, submitRemoteTxns(t, pool, senders[i], txn), "fee cap %d", tc.feeCap)

		var kept []uint64
		for _, mt := range pool.byHash {
			require.Equal(t, BaseFeeSubPool, mt.currentSubPool)
			kept = append(kept, mt.minFeeCap.Uint64())
		}
		require.ElementsMatch(t, tc.kept, kept, "after fee cap %d", tc.feeCap)
	}
}

func TestTxnDemotedToFullBaseFeePoolReturnsToPending(t *testing.T) {
	_, pool, _, _ := newTestPool(t)
	senders := []common.Address{{1}, {2}}
	pool.baseFee.limit = 1
	low, paying := newTestTxnSlot(0, 0, 1, 10, 21_000), newTestTxnSlot(0, 0, 1, 90, 21_000)
	low.IDHash[0], paying.IDHash[0] = 1, 2

	announceBaseFee(t, pool, 1, 50, senders...)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, senders[0], low))
	announceBaseFee(t, pool, 2, 50, senders...)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, senders[1], paying))
	require.Equal(t, 1, pool.pending.Len())
	require.Equal(t, 1, pool.baseFee.Len())

	announceBaseFee(t, pool, 3, 100, senders...)
	require.NotContains(t, pool.byHash, string(low.IDHash[:]), "the overflow must drop the lower fee cap")
	require.Contains(t, pool.byHash, string(paying.IDHash[:]))

	announceBaseFee(t, pool, 4, 50, senders...)
	require.Equal(t, PendingSubPool, pool.byHash[string(paying.IDHash[:])].currentSubPool)
}

func TestBaseFeeOverflowOnNonceChain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		feeCaps [3]uint64
		evicted int
	}{
		{name: "tail of the cheapest chain", feeCaps: [3]uint64{50, 10, 90}, evicted: 2},
		{name: "cheapest transaction before a longer chain", feeCaps: [3]uint64{10, 90, 80}, evicted: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pool, _, _ := newTestPool(t)
			senders := []common.Address{{1}, {2}}
			pool.baseFee.limit = 2
			txns := make([]*TxnSlot, len(tc.feeCaps))
			for i, nonce := range []uint64{0, 0, 1} {
				txns[i] = newTestTxnSlot(nonce, 0, 1, tc.feeCaps[i], 21_000)
				txns[i].IDHash[0] = byte(i + 1)
			}

			announceBaseFee(t, pool, 1, 100, senders...)
			submitRemoteTxns(t, pool, senders[0], txns[0])
			submitRemoteTxns(t, pool, senders[1], txns[1], txns[2])
			for i, txn := range txns {
				_, kept := pool.byHash[string(txn.IDHash[:])]
				require.Equal(t, i != tc.evicted, kept, "transaction %d", i)
			}
		})
	}
}

func TestTotalCapacityEvictsLowestFeeCapBelowBaseFee(t *testing.T) {
	ctx, pool, _ := keyedFramePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.balance = common.Ether
	senders := []common.Address{{1}, {2}, {3}}
	low, ordinary, high := framePoolSlot(t, senders[0], 1, 10), newTestTxnSlot(0, 0, 1, 50, 21_000), framePoolSlot(t, senders[2], 1, 90)
	ordinary.IDHash[0] = 1
	for i, txn := range []*TxnSlot{low, ordinary, high} {
		backend.payer = senders[i]
		announceBaseFee(t, pool, uint64(i+1), 100, senders[i])
		var txns TxnSlots
		txns.Append(txn, senders[i][:], false)
		reasons, err := pool.addNewTxns(ctx, txns, nil)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	}
	require.Equal(t, 3, pool.baseFee.Len())

	pool.lock.Lock()
	defer pool.lock.Unlock()
	pool.parkFrameLocked(pool.byHash[string(low.IDHash[:])], "test")
	pool.parkFrameLocked(pool.byHash[string(high.IDHash[:])], "test")
	pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 1, 0
	pool.enforceTotalCapacity(100)

	require.Len(t, pool.byHash, 2)
	require.NotContains(t, pool.byHash, string(low.IDHash[:]))
}

func TestOverflowKeepsTxnsBeforeLocal(t *testing.T) {
	type submission struct {
		sender        byte
		nonce, feeCap uint64
		local         bool
		want          txpoolcfg.DiscardReason
	}
	remote := func(nonce, feeCap uint64) submission {
		return submission{1, nonce, feeCap, false, txpoolcfg.Success}
	}
	local := func(nonce uint64, want txpoolcfg.DiscardReason) submission {
		return submission{1, nonce, 10, true, want}
	}
	paying := func(sender byte, want txpoolcfg.DiscardReason) submission {
		return submission{sender, 0, 90, false, want}
	}
	for _, pool := range []struct {
		name     string
		baseFee  uint64
		want     SubPoolType
		overflow txpoolcfg.DiscardReason
	}{
		{name: "pending", baseFee: 5, want: PendingSubPool, overflow: txpoolcfg.PendingPoolOverflow},
		{name: "base fee", baseFee: 100, want: BaseFeeSubPool, overflow: txpoolcfg.BaseFeePoolOverflow},
	} {
		for _, tc := range []struct {
			name  string
			limit int
			txns  []submission
			kept  []int
		}{
			{
				name: "remote transactions before a local one", limit: 3, kept: []int{0, 1, 2},
				txns: []submission{remote(0, 10), remote(1, 10), local(2, txpoolcfg.Success), paying(2, pool.overflow)},
			},
			{
				name: "remote transaction between local ones", limit: 3, kept: []int{0, 1, 2},
				txns: []submission{local(0, txpoolcfg.Success), remote(1, 10), local(2, txpoolcfg.Success), paying(2, pool.overflow)},
			},
			{
				name: "no room for the local transaction", limit: 1, kept: []int{2},
				txns: []submission{remote(0, 10), local(1, pool.overflow), paying(2, txpoolcfg.Success)},
			},
			{
				name: "no room for the last of two local transactions", limit: 2, kept: []int{0, 1},
				txns: []submission{remote(0, 10), local(1, txpoolcfg.Success), local(2, pool.overflow), paying(2, pool.overflow)},
			},
			{
				name: "no room for the local transaction beside another local sender", limit: 2, kept: []int{0, 1},
				txns: []submission{remote(0, 95), {2, 0, 50, true, txpoolcfg.Success}, local(1, pool.overflow)},
			},
			{
				name: "remote transaction worse than another one before the local one arrives", limit: 3, kept: []int{0, 1, 2},
				txns: []submission{remote(0, 10), paying(2, txpoolcfg.Success), local(1, txpoolcfg.Success)},
			},
			{
				name: "remote transaction after the local one", limit: 3, kept: []int{0, 1, 3},
				txns: []submission{remote(0, 10), local(1, txpoolcfg.Success), remote(2, 10), paying(2, txpoolcfg.Success)},
			},
			{
				name: "local transaction replaced by a remote one", limit: 2, kept: []int{3, 4},
				txns: []submission{remote(0, 10), local(1, txpoolcfg.Success), remote(1, 11), paying(2, txpoolcfg.Success), paying(3, txpoolcfg.Success)},
			},
			{
				name: "local transaction removed by the refresh", limit: 2, kept: []int{2, 3},
				txns: []submission{remote(0, 10), local(100, txpoolcfg.NonceTooDistant), paying(2, txpoolcfg.Success), paying(3, txpoolcfg.Success)},
			},
		} {
			t.Run(pool.name+"/"+tc.name, func(t *testing.T) {
				ctx, p, _, _ := newTestPool(t)
				p.pending.limit, p.baseFee.limit = tc.limit, tc.limit
				announceBaseFee(t, p, 1, pool.baseFee, common.Address{1}, common.Address{2}, common.Address{3})
				for i, txn := range tc.txns {
					sender := common.Address{txn.sender}
					slot := newTestTxnSlot(txn.nonce, 0, 1, txn.feeCap, 21_000)
					slot.IDHash[0] = byte(i + 1)
					if txn.local {
						require.Equal(t, txn.want, addLocalFrame(t, ctx, p, sender, slot), "transaction %d", i)
					} else {
						require.Equal(t, []txpoolcfg.DiscardReason{txn.want}, submitRemoteTxns(t, p, sender, slot), "transaction %d", i)
					}
				}

				var kept []int
				for _, mt := range p.byHash {
					require.Equal(t, pool.want, mt.currentSubPool)
					kept = append(kept, int(mt.TxnSlot.IDHash[0])-1)
				}
				require.ElementsMatch(t, tc.kept, kept)
				requireSubPoolHeapsInOrder(t, p)
			})
		}
	}
}

func TestTotalCapacityReranksParkedFrameAfterItsLocalSuccessor(t *testing.T) {
	ctx, pool, _ := keyedFramePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.balance = common.Ether
	senders := []common.Address{{1}, {2}}
	remoteFrame, localFrame := framePoolSlot(t, senders[0], 1, 30), framePoolSlot(t, senders[1], 1, 20)
	successor := newTestTxnSlot(1, 0, 1, 5, 21_000)
	successor.IDHash[0] = 1
	announceBaseFee(t, pool, 1, 100, senders...)
	for _, txn := range []struct {
		slot   *TxnSlot
		sender common.Address
		local  bool
	}{{remoteFrame, senders[0], false}, {successor, senders[0], true}, {localFrame, senders[1], true}} {
		backend.payer = txn.sender
		var txns TxnSlots
		txns.Append(txn.slot, txn.sender[:], txn.local)
		reasons, err := pool.addNewTxns(ctx, txns, nil)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	}

	pool.lock.Lock()
	defer pool.lock.Unlock()
	pool.parkFrameLocked(pool.byHash[string(remoteFrame.IDHash[:])], "test")
	pool.parkFrameLocked(pool.byHash[string(localFrame.IDHash[:])], "test")
	pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 0, 0
	pool.enforceTotalCapacity(100)

	require.Len(t, pool.byHash, 1)
	require.Contains(t, pool.byHash, string(localFrame.IDHash[:]))
}

func TestLocalKeyedFrameDoesNotProtectAccountNonces(t *testing.T) {
	sender, rival := common.Address{1}, common.Address{2}
	for _, tc := range []struct {
		name         string
		localFeeCaps []uint64
	}{
		{"no local transaction with an account nonce", nil},
		{"local transaction with an account nonce is evicted", []uint64{5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _ := keyedFramePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.balance, backend.payer = common.Ether, sender
			pool.baseFee.limit = 2
			announceBaseFee(t, pool, 1, 100, sender, rival)
			submit := func(slot *TxnSlot, from common.Address, local bool) {
				var txns TxnSlots
				txns.Append(slot, from[:], local)
				_, err := pool.addNewTxns(ctx, txns, nil)
				require.NoError(t, err)
			}
			remote := newTestTxnSlot(0, 0, 1, 10, 21_000)
			remote.IDHash[0] = 1
			keyed := framePoolSlot(t, sender, 1, 50, *uint256.NewInt(1))
			paying := newTestTxnSlot(0, 0, 1, 20, 21_000)
			paying.IDHash[0] = 2
			submit(remote, sender, false)
			submit(keyed, sender, true)
			for i, feeCap := range tc.localFeeCaps {
				slot := newTestTxnSlot(uint64(i+1), 0, 1, feeCap, 21_000)
				slot.IDHash[0] = byte(i + 3)
				submit(slot, sender, true)
				require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
			}
			require.Contains(t, pool.byHash, string(remote.IDHash[:]))

			submit(paying, rival, false)
			require.Contains(t, pool.byHash, string(keyed.IDHash[:]))
			require.Contains(t, pool.byHash, string(paying.IDHash[:]))
			require.NotContains(t, pool.byHash, string(remote.IDHash[:]))
		})
	}
}

func TestEvictionRanksGappedParkedFrameAndQueuedTxnOneWay(t *testing.T) {
	queued := newMetaTxn(newTestTxnSlot(1, 1, 1, 100, 21_000), false, 0)
	frame := newMetaTxn(framePoolSlot(t, common.Address{2}, 1, 200), false, 0)
	queued.currentSubPool = QueuedSubPool
	queued.minFeeCap, queued.nonceDistance = *uint256.NewInt(100), 1
	frame.minFeeCap, frame.nonceDistance = *uint256.NewInt(200), 2
	queued.subPool, frame.subPool = EnoughBalance|NotTooMuchGas, EnoughBalance|NotTooMuchGas

	require.True(t, frame.worse(queued, *uint256.NewInt(1)), "the frame is further from the account nonce")
	require.False(t, queued.worse(frame, *uint256.NewInt(1)))
}

func addLocalFrame(t *testing.T, ctx context.Context, pool *TxPool, sender common.Address, slot *TxnSlot) txpoolcfg.DiscardReason {
	t.Helper()
	var txns TxnSlots
	txns.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Len(t, reasons, 1)
	return reasons[0]
}

func requireSubPoolHeapsInOrder(t *testing.T, pool *TxPool) {
	t.Helper()
	type orderedQueue interface {
		Len() int
		Less(i, j int) bool
	}
	bestIndex := func(mt *metaTxn) int { return mt.bestIndex }
	worstIndex := func(mt *metaTxn) int { return mt.worstIndex }
	check := func(name string, queue orderedQueue, ms []*metaTxn, index func(*metaTxn) int, sorted bool) {
		require.Len(t, ms, queue.Len(), "%s len", name)
		for i, mt := range ms {
			require.Equal(t, i, index(mt), "%s index", name)
			if i == 0 {
				continue
			}
			parent := (i - 1) / 2
			if sorted {
				parent = i - 1
			}
			require.False(t, queue.Less(i, parent), "%s order at index %d", name, i)
		}
	}
	check("pending best", pool.pending.best, pool.pending.best.ms, bestIndex, true)
	check("pending worst", pool.pending.worst, pool.pending.worst.ms, worstIndex, false)
	check("base-fee best", pool.baseFee.best, pool.baseFee.best.ms, bestIndex, false)
	check("base-fee worst", pool.baseFee.worst, pool.baseFee.worst.ms, worstIndex, false)
	check("queued best", pool.queued.best, pool.queued.best.ms, bestIndex, false)
	check("queued worst", pool.queued.worst, pool.queued.worst.ms, worstIndex, false)
}

func announceBaseFee(t *testing.T, pool *TxPool, height, baseFee uint64, accounts ...common.Address) {
	t.Helper()
	block := newBlockChangeForAccounts(common.Hash{byte(height)}, 0, accounts...)
	block.ChangeBatch[0].BlockHeight = height
	block.PendingBlockBaseFee = baseFee
	block.BlockGasLimit = 1_000_000
	require.NoError(t, pool.OnNewBlock(t.Context(), block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
}
