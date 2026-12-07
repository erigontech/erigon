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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

type countingCache struct {
	kvcache.Cache
	reads map[common.Address]int
}

func newCountingCache(cache kvcache.Cache) *countingCache {
	return &countingCache{Cache: cache, reads: make(map[common.Address]int)}
}

func (c *countingCache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	view, err := c.Cache.View(ctx, tx)
	if err != nil {
		return nil, err
	}
	return countingCacheView{CacheView: view, reads: c.reads}, nil
}

type countingCacheView struct {
	kvcache.CacheView
	reads map[common.Address]int
}

func (v countingCacheView) Get(address []byte) ([]byte, error) {
	v.reads[common.BytesToAddress(address)]++
	return v.CacheView.Get(address)
}

func (v countingCacheView) GetCode(address []byte) ([]byte, error) {
	v.reads[common.BytesToAddress(address)]++
	return v.CacheView.GetCode(address)
}

func queuedSenderFixture(senderCount int) ([]common.Address, TxnSlots) {
	senders := make([]common.Address, senderCount)
	var txns TxnSlots
	for i := range senders {
		binary.BigEndian.PutUint64(senders[i][12:], uint64(i+1))
		txn := newTestTxnSlot(1, 0, 10, 200, 21_000)
		binary.BigEndian.PutUint64(txn.IDHash[24:], uint64(i+1))
		txns.Append(txn, senders[i][:], true)
	}
	return senders, txns
}

func TestPoolReopensStateAfterNewBlock(t *testing.T) {
	for _, mode := range []string{"local", "remote", "reload"} {
		for _, height := range []uint64{0, 1} {
			t.Run(fmt.Sprintf("%s/height=%d", mode, height), func(t *testing.T) {
				ctx, pool, poolDB, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
				pool.started.Store(mode != "reload")
				var txns TxnSlots
				for nonce := range uint64(3) {
					txn := newTestTxnSlot(nonce, 0, 1, 2, 100_000)
					txn.IDHash = txn.Txn.Hash()
					txns.Append(txn, sender[:], mode == "local")
				}
				if mode == "reload" {
					require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
						for _, txn := range txns.Txns {
							var encoded bytes.Buffer
							if err := txn.Txn.MarshalBinary(&encoded); err != nil {
								return err
							}
							if err := tx.Put(kv.PoolTransaction, txn.IDHash[:], append(sender[:], encoded.Bytes()...)); err != nil {
								return err
							}
						}
						return nil
					}))
				}

				probe := &stateViewProbe{Cache: pool._stateCache}
				pool._stateCache = probe
				probe.onView = func() {
					require.True(t, pool.lock.TryLock(), "opening state must allow block updates")
					pool.lock.Unlock()
					account := accounts.Account{
						Nonce:    1,
						Balance:  *uint256.NewInt(common.Ether),
						CodeHash: testDelegation.Hash,
					}
					encoded := accounts.SerialiseV3(&account)
					writeTestSenderState(t, ctx, coreDB, pool.logger, sender, encoded, 1)
					require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
						return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 1))
					}))
					require.NoError(t, pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
						StateVersionId:      1,
						PendingBlockBaseFee: 1,
						BlockGasLimit:       1_000_000,
						ChangeBatch: []*remoteproto.StateChange{{
							BlockHeight: height,
							BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
							Changes: []*remoteproto.AccountChange{{
								Action:  remoteproto.Action_UPSERT_CODE,
								Code:    testDelegation.Bytes,
								Address: gointerfaces.ConvertAddressToH160(sender),
								Data:    encoded,
							}},
						}},
					}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				}

				switch mode {
				case "local":
					reasons, err := pool.AddLocalTxns(ctx, txns)
					require.NoError(t, err)
					require.Equal(t, []txpoolcfg.DiscardReason{
						txpoolcfg.NonceTooLow, txpoolcfg.Success, txpoolcfg.DelegatedNonceGap,
					}, reasons)
				case "remote":
					pool.AddRemoteTxns(ctx, txns, nil, nil)
					require.NoError(t, pool.processRemoteTxns(ctx))
				case "reload":
					require.NoError(t, pool.start(ctx))
				}
				require.Nil(t, probe.onView, "the new block must overtake the old state view")
				checkPool := func() {
					pending, baseFee, queued := pool.CountContent()
					require.Equal(t, 1, pending)
					require.Zero(t, baseFee+queued)
					require.NotContains(t, pool.byHash, string(txns.Txns[0].IDHash[:]))
					require.Contains(t, pool.byHash, string(txns.Txns[1].IDHash[:]))
					require.NotContains(t, pool.byHash, string(txns.Txns[2].IDHash[:]))
				}
				checkPool()
				require.NoError(t, pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
					StateVersionId:      1,
					PendingBlockBaseFee: 1,
					BlockGasLimit:       1_000_000,
					ChangeBatch: []*remoteproto.StateChange{{
						BlockHeight: height + 1,
						BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{2}),
					}},
				}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				checkPool()
			})
		}
	}
}

func TestQueuedSendersAreNotRefreshedAfterAdmissionBlock(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t)
	cache := newCountingCache(pool._stateCache)
	pool._stateCache = cache
	senders, txns := queuedSenderFixture(100)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, senders...), TxnSlots{}, TxnSlots{}, TxnSlots{}))

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Len(t, reasons, len(senders))
	require.Equal(t, len(senders), pool.queued.Len())
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	clear(cache.reads)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{3}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	for _, sender := range senders {
		require.Zero(t, cache.reads[sender], "sender must not be refreshed after its admission block")
	}
}

func TestQueuedSenderIsRefreshedOnceAfterAdmission(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	cache := newCountingCache(pool._stateCache)
	pool._stateCache = cache

	txn := newTestTxnSlot(1, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Equal(t, 1, pool.queued.Len())
	clear(cache.reads)

	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, 1, cache.reads[sender])
	clear(cache.reads)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{3}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Zero(t, cache.reads[sender])
}

func TestDiscardedQueuedSenderIsNotMarkedForRefresh(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.queued.limit = 0

	txn := newTestTxnSlot(1, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.QueuedPoolOverflow}, reasons)
	require.NotContains(t, pool.queuedSendersToRefresh, txn.SenderID)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
}

func TestQueuedSenderMarksFollowCommittedTip(t *testing.T) {
	ctx, pool, _, db := newTestPool(t)
	cache := newCountingCache(pool._stateCache)
	pool._stateCache = cache
	senders, txns := queuedSenderFixture(100)
	initial := newBlockChangeForAccounts(common.Hash{1}, 0, senders...)
	for _, sender := range senders {
		writeTestSenderState(t, ctx, db, pool.logger, sender, initial.ChangeBatch[0].Changes[0].Data, 0)
	}
	initial.StateVersionId = committedPoolTestVersion(t, ctx, db)
	require.NoError(t, pool.OnNewBlock(ctx, initial, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Len(t, reasons, len(senders))
	require.Equal(t, len(senders), pool.queued.Len())

	clear(cache.reads)
	for blockNum := uint64(1); blockNum <= 5; blockNum++ {
		block := newBlockChangeForAccounts(common.Hash{byte(blockNum + 1)}, 0)
		block.ChangeBatch[0].BlockHeight = blockNum
		block.StateVersionId = committedPoolTestVersion(t, ctx, db) + 1
		require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
		if blockNum == 2 {
			for _, sender := range senders {
				require.Positive(t, cache.reads[sender])
			}
			clear(cache.reads)
		}
		commitPoolTestStateVersion(t, ctx, db)
		require.Equal(t, block.StateVersionId, committedPoolTestVersion(t, ctx, db))
	}

	require.Empty(t, cache.reads)
	require.Empty(t, pool.queuedSendersToRefresh)
}

func TestDiscardedSenderMarkDoesNotSurviveFlush(t *testing.T) {
	ctx, pool, _, db := newTestPool(t)
	sender := common.Address{1}
	initial := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	writeTestSenderState(t, ctx, db, pool.logger, sender, initial.ChangeBatch[0].Changes[0].Data, 0)
	initial.StateVersionId = committedPoolTestVersion(t, ctx, db)
	require.NoError(t, pool.OnNewBlock(ctx, initial, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	txn := newTestTxnSlot(1, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	state := accounts.Account{Nonce: 2, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	writeTestSenderState(t, ctx, db, pool.logger, sender, accounts.SerialiseV3(&state), 2)
	commitPoolTestStateVersion(t, ctx, db)
	commitPoolTestStateVersion(t, ctx, db)

	discard := newBlockChangeForAccounts(common.Hash{2}, 2, sender)
	discard.ChangeBatch[0].BlockHeight = 1
	discard.StateVersionId = committedPoolTestVersion(t, ctx, db) + 1
	require.NoError(t, pool.OnNewBlock(ctx, discard, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Zero(t, pool.queued.Len())
	require.NotContains(t, pool.queuedSendersToRefresh, txn.SenderID)
	pool.queuedSendersToRefresh[txn.SenderID] = discard.StateVersionId
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.NotContains(t, pool.queuedSendersToRefresh, txn.SenderID)
	require.NotContains(t, pool.senders.senderID2Addr, txn.SenderID)

	next := newBlockChangeForAccounts(common.Hash{3}, 0)
	next.ChangeBatch[0].BlockHeight = 2
	next.StateVersionId = discard.StateVersionId + 1
	require.NoError(t, pool.OnNewBlock(ctx, next, TxnSlots{}, TxnSlots{}, TxnSlots{}))
}

func TestQueuedSenderPromotesAfterPrecommitRefresh(t *testing.T) {
	for _, mode := range []string{"local", "remote"} {
		for _, cache := range []string{"coherent", "latest-batch"} {
			t.Run(mode+"/"+cache, func(t *testing.T) {
				ctx, pool, _, db := newTestPool(t)
				if cache == "latest-batch" {
					pool._stateCache = kvcache.NewLatestBatchCache()
				}
				sender := common.Address{1}
				seed := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
				writeTestSenderState(t, ctx, db, pool.logger, sender, seed.ChangeBatch[0].Changes[0].Data, 0)
				seed.StateVersionId = committedPoolTestVersion(t, ctx, db)
				require.NoError(t, pool.OnNewBlock(ctx, seed, TxnSlots{}, TxnSlots{}, TxnSlots{}))

				var txns TxnSlots
				txns.Append(encodeRemoteTxn(t, newTestTxnSlot(1, 0, 1, 2, 21_000)), sender[:], mode == "local")
				if mode == "local" {
					reasons, err := pool.AddLocalTxns(ctx, txns)
					require.NoError(t, err)
					require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				} else {
					pool.AddRemoteTxns(ctx, txns, nil, nil)
					require.NoError(t, pool.processRemoteTxns(ctx))
				}
				require.Equal(t, 1, pool.queued.Len())

				block := newBlockChangeForAccounts(common.Hash{2}, 1, sender)
				block.ChangeBatch[0].BlockHeight = 1
				block.StateVersionId = seed.StateVersionId + 1
				var mined TxnSlots
				mined.Append(encodeRemoteTxn(t, newTestTxnSlot(0, 0, 1, 2, 21_000)), sender[:], false)
				require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, mined))
				writeTestSenderState(t, ctx, db, pool.logger, sender, block.ChangeBatch[0].Changes[0].Data, 1)
				require.Equal(t, block.StateVersionId, committedPoolTestVersion(t, ctx, db))

				next := newBlockChangeForAccounts(common.Hash{3}, 0)
				next.ChangeBatch[0].BlockHeight = 2
				next.StateVersionId = block.StateVersionId + 1
				require.NoError(t, pool.OnNewBlock(ctx, next, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				pending, _, queued := pool.CountContent()
				require.Equal(t, [2]int{1, 0}, [2]int{pending, queued}, "pending and queued after the nonce 0 block commits")
			})
		}
	}
}

func TestQueuedSenderWithIncarnationPromotesOnNonceChange(t *testing.T) {
	for _, cache := range []string{"coherent", "latest-batch"} {
		t.Run(cache, func(t *testing.T) {
			ctx, pool, _, db := newTestPool(t)
			if cache == "latest-batch" {
				pool._stateCache = kvcache.NewLatestBatchCache()
			}
			sender := common.Address{1}
			account := accounts.Account{Incarnation: 1, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
			block := func(height uint64, address common.Address, state accounts.Account) *remoteproto.StateChangeBatch {
				batch := newBlockChangeForAccounts(common.Hash{byte(height + 1)}, state.Nonce, address)
				batch.ChangeBatch[0].BlockHeight = height
				change := batch.ChangeBatch[0].Changes[0]
				change.Incarnation = state.Incarnation
				change.Data = accounts.SerialiseV3(&state)
				writeTestSenderState(t, ctx, db, pool.logger, address, change.Data, height)
				batch.StateVersionId = committedPoolTestVersion(t, ctx, db)
				return batch
			}
			require.NoError(t, pool.OnNewBlock(ctx, block(0, sender, account), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			var txns TxnSlots
			txns.Append(encodeRemoteTxn(t, newTestTxnSlot(1, 0, 1, 2, 21_000)), sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			require.NoError(t, pool.OnNewBlock(ctx, block(1, common.Address{2}, accounts.Account{Balance: *uint256.NewInt(1)}), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			require.Equal(t, 1, pool.queued.Len())

			var mined TxnSlots
			mined.Append(encodeRemoteTxn(t, newTestTxnSlot(0, 0, 1, 2, 21_000)), sender[:], false)
			account.Nonce++
			require.NoError(t, pool.OnNewBlock(ctx, block(2, sender, account), TxnSlots{}, TxnSlots{}, mined))
			pending, _, queued := pool.CountContent()
			require.Equal(t, [2]int{1, 0}, [2]int{pending, queued}, "pending and queued after the incarnation 1 sender nonce advances")
		})
	}
}

func committedPoolTestVersion(t testing.TB, ctx context.Context, db kv.TemporalRwDB) uint64 {
	t.Helper()
	var version uint64
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		var err error
		version, err = tx.ReadSequence(string(kv.PlainStateVersion))
		return err
	}))
	return version
}

func commitPoolTestStateVersion(t testing.TB, ctx context.Context, db kv.TemporalRwDB) uint64 {
	t.Helper()
	var version uint64
	require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		var err error
		version, err = rawdb.IncrementStateVersion(tx)
		return err
	}))
	return version
}

func TestRestoredFramePromotesAfterPrecommitAdmission(t *testing.T) {
	for _, cache := range []string{"coherent", "latest-batch"} {
		t.Run(cache, func(t *testing.T) {
			ctx, pool, sender := keyedFramePoolEnv(t)
			pool.ethBackend = &frameValidationBackend{payer: sender, balance: common.Ether, valid: true}
			if cache == "latest-batch" {
				pool._stateCache = kvcache.NewLatestBatchCache()
			}
			pool.started.Store(false)
			pool.chainID.SetUint64(1)
			db := pool._chainDB.(kv.TemporalRwDB)
			seed := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
			writeTestSenderState(t, ctx, db, pool.logger, sender, seed.ChangeBatch[0].Changes[0].Data, 0)
			seed.StateVersionId = committedPoolTestVersion(t, ctx, db)
			require.NoError(t, pool.OnNewBlock(ctx, seed, TxnSlots{}, TxnSlots{}, TxnSlots{}))

			frame := framePoolSlotWithNonce(t, sender, 1, 1, 2)
			require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
				return tx.Put(kv.PoolTransaction, frame.IDHash[:], append(sender[:], frame.Rlp...))
			}))
			block := newBlockChangeForAccounts(common.Hash{2}, 1, sender)
			block.ChangeBatch[0].BlockHeight = 1
			block.StateVersionId = seed.StateVersionId + 1
			var mined TxnSlots
			mined.Append(encodeRemoteTxn(t, newTestTxnSlot(0, 0, 1, 2, 21_000)), sender[:], false)
			require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, mined))
			require.NoError(t, pool.start(ctx))
			restored := pool.byHash[string(frame.IDHash[:])]
			require.NotNil(t, restored)
			require.NotNil(t, restored.TxnSlot.frameValidation)
			writeTestSenderState(t, ctx, db, pool.logger, sender, block.ChangeBatch[0].Changes[0].Data, 1)
			require.Equal(t, block.StateVersionId, committedPoolTestVersion(t, ctx, db))

			next := newBlockChangeForAccounts(common.Hash{3}, 0)
			next.ChangeBatch[0].BlockHeight = 2
			next.StateVersionId = block.StateVersionId + 1
			require.NoError(t, pool.OnNewBlock(ctx, next, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			pending, _, queued := pool.CountContent()
			require.Equal(t, [2]int{1, 0}, [2]int{pending, queued}, "pending and queued after the restored frame's nonce becomes current")
		})
	}
}
