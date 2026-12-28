// Copyright 2021 The Erigon Authors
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
	"encoding/binary"
	"fmt"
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
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func BenchmarkCountContent(b *testing.B) {
	for _, frames := range []int{0, 100, 10_000} {
		b.Run(fmt.Sprintf("frames=%d", frames), func(b *testing.B) {
			pool := &TxPool{
				pending: NewPendingSubPool(PendingSubPool, frames),
				baseFee: NewSubPool(BaseFeeSubPool, frames),
				queued:  NewSubPool(QueuedSubPool, frames),
				byHash:  make(map[string]*metaTxn, frames),
				all:     &BySenderAndNonce{senderIDFrameTxn: make(map[uint64]*metaTxn, frames)},
			}
			for i := range frames {
				mt := &metaTxn{}
				pool.byHash[fmt.Sprint(i)] = mt
				pool.all.senderIDFrameTxn[uint64(i)] = mt
			}
			pending, baseFee, queued := pool.CountContent()
			require.Zero(b, pending+baseFee)
			require.Equal(b, frames, queued)
			b.ReportAllocs()
			for b.Loop() {
				pool.CountContent()
			}
		})
	}
}

func BenchmarkRejectRemoteTxns(b *testing.B) {
	for _, reason := range []string{"duplicate", "byte budget"} {
		b.Run(reason, func(b *testing.B) {
			pool := &TxPool{
				unprocessedRemoteTxns:   &TxnSlots{},
				unprocessedRemoteByHash: make(map[string]*TxnSlot),
			}
			var packet TxnSlots
			sender := common.Address{1}
			for i := range 256 {
				txn := newTestTxnSlot(uint64(i), 0, 1, 2, 21_000)
				txn.Rlp, txn.Size = make([]byte, 512), 512
				binary.BigEndian.PutUint64(txn.IDHash[24:], uint64(i))
				packet.Append(txn, sender[:], false)
			}
			pool.AddRemoteTxns(b.Context(), packet, nil, nil)
			if reason == "byte budget" {
				pool.unprocessedRemoteBytes = remoteTxnQueueByteLimit - 1
				clear(pool.unprocessedRemoteByHash)
			}
			b.ReportAllocs()
			for b.Loop() {
				pool.AddRemoteTxns(b.Context(), packet, nil, nil)
			}
		})
	}
}

func BenchmarkProcessRemoteTxns(b *testing.B) {
	require := require.New(b)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(b, datadir.New(b.TempDir()))
	db := mdbxtest.NewTestPoolDB(b)
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	require.NotNil(pool)

	// Start the transaction pool
	err = pool.start(ctx)
	require.NoError(err)

	// Set up initial blockchain state
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}

	// Create 100 test accounts with 1 ETH balance each
	for i := range 100 {
		var addr [20]byte
		addr[0] = uint8(i + 1)
		acc := accounts.Account{
			Nonce:       0,
			Balance:     *uint256.NewInt(1 * common.Ether),
			CodeHash:    accounts.EmptyCodeHash,
			Incarnation: 1,
		}
		v := accounts.SerialiseV3(&acc)
		change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
			Action:  remoteproto.Action_UPSERT,
			Address: gointerfaces.ConvertAddressToH160(addr),
			Data:    v,
		})
	}

	// Apply the initial state to the pool
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	// Create test transactions for benchmarking
	var testTxns TxnSlots
	for i := 0; i < b.N; i++ {
		var addr [20]byte
		addr[0] = uint8(i%100 + 1)                                          // Use one of our test accounts
		txnSlot := newTestTxnSlot(uint64(i/100), 0, 300000, 300000, 100000) // Different nonce for each account
		txnSlot.IDHash[0] = uint8(i + 1)
		testTxns.Append(txnSlot, addr[:], true)
	}

	b.ResetTimer()

	// Run the benchmark: process transactions one by one
	// This measures the performance of adding and processing remote transactions
	for i := 0; i < b.N; i++ {
		pool.AddRemoteTxns(ctx, TxnSlots{testTxns.Txns[i : i+1], testTxns.Senders[i : i+1], testTxns.IsLocal[i : i+1]}, nil, nil)
		err := pool.processRemoteTxns(ctx)
		require.NoError(err)
	}

	b.StopTimer()

	// Log final pool statistics after processing all transactions
	pending, baseFee, queued := pool.CountContent()
	b.Logf("Final pool stats - pending: %d, baseFee: %d, queued: %d", pending, baseFee, queued)
}

func BenchmarkOnNewBlockQueuedSenders(b *testing.B) {
	b.Run("committed", func(b *testing.B) {
		benchmarkOnNewBlockQueuedSenders(b, false)
	})
	b.Run("beforeCommit", func(b *testing.B) {
		benchmarkOnNewBlockQueuedSenders(b, true)
	})
}

func benchmarkOnNewBlockQueuedSenders(b *testing.B, beforeCommit bool) {
	const senderCount = 10_000

	ctx := b.Context()
	_, pool, _, coreDB := newTestPool(b, chain.TestChainOsakaConfig)
	senders, txns := queuedSenderFixture(senderCount)
	initial := newBlockChangeForAccounts(common.Hash{1}, 0, senders...)
	initial.PendingBlockBaseFee = 100
	initial.BlockGasLimit = 60_000_000
	require.NoError(b, pool.OnNewBlock(ctx, initial, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(b, err)
	require.Len(b, reasons, senderCount)
	for _, reason := range reasons {
		require.Equal(b, txpoolcfg.Success, reason)
	}
	require.Equal(b, senderCount, pool.queued.Len())
	block := newBlockChangeForAccounts(common.Hash{2}, 0, senders[:min(len(senders), 256)]...)
	block.PendingBlockBaseFee = initial.PendingBlockBaseFee
	block.BlockGasLimit = initial.BlockGasLimit
	block.ChangeBatch[0].BlockHeight = 1
	committedVersion := committedPoolTestVersion(b, ctx, coreDB)
	if !beforeCommit {
		require.NoError(b, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}
	b.ReportAllocs()
	for b.Loop() {
		if beforeCommit {
			block.StateVersionId = committedVersion + 1
			block.ChangeBatch[0].BlockHeight++
		}
		require.NoError(b, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
		if beforeCommit {
			b.StopTimer()
			committedVersion = commitPoolTestStateVersion(b, ctx, coreDB)
			b.StartTimer()
		}
	}
}

func BenchmarkNonceRetryPrepare(b *testing.B) {
	for _, tc := range []struct {
		name, fork      string
		txnNonce        uint64
		senderNonce     uint64
		cached          bool
		ordinarySenders uint8
	}{
		{name: "fresh_blob_cancun", fork: "Cancun"},
		{name: "distant_cancun", fork: "Cancun", txnNonce: 1000, cached: true},
		{name: "eligible_cancun", fork: "Cancun", txnNonce: 1000, senderNonce: 1000, cached: true},
		{name: "mixed_distant_cancun", fork: "Cancun", txnNonce: 1000, cached: true, ordinarySenders: 1},
		{name: "mixed_128_senders_cancun", fork: "Cancun", txnNonce: 1000, cached: true, ordinarySenders: 128},
		{name: "fresh_blob_osaka", fork: "Osaka"},
		{name: "distant_osaka", fork: "Osaka", txnNonce: 1000, cached: true},
		{name: "eligible_osaka", fork: "Osaka", txnNonce: 1000, senderNonce: 1000, cached: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pool, slot := nonceRetryBlob(b, tc.fork, tc.txnNonce)
			sender := common.Address{1}
			var txns TxnSlots
			txns.Append(slot, sender[:], false)
			if tc.cached {
				reasons, err := pool.AddLocalTxns(b.Context(), txns)
				require.NoError(b, err)
				require.Equal(b, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			}
			if tc.senderNonce != 0 {
				nonceRetrySender(b, pool, tc.senderNonce)
			}
			for i := range tc.ordinarySenders {
				ordinarySender := common.Address{i + 1}
				txns.Append(newTestTxnSlot(0, 0, 300_000, 300_000, 100_000), ordinarySender[:], false)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				_, err := pool.prepareTxns(b.Context(), txns, nil)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
