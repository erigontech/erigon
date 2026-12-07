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
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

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

// commitBeforeViewCache serves plain database snapshots and commits the announced
// block just before the pool selects its view, as an in-process cache does when the
// block commits and drops its overlay right after the pool opened its snapshot.
type commitBeforeViewCache struct {
	kvcache.Cache
	commit func()
}

func (c *commitBeforeViewCache) OnNewBlock(*remoteproto.StateChangeBatch) {}

func (c *commitBeforeViewCache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	if commit := c.commit; commit != nil {
		c.commit = nil
		commit()
	}
	return c.Cache.View(ctx, tx)
}

func TestOnNewBlockReadsStateCommittedBeforeView(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	var txns TxnSlots
	for nonce := range uint64(2) {
		txn := newTestTxnSlot(nonce, 0, 1, 2, 100_000)
		txn.IDHash = txn.Txn.Hash()
		txns.Append(txn, sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	pool._stateCache = &commitBeforeViewCache{Cache: kvcache.NewLatestBatchCache(), commit: func() {
		account := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
		writeTestSenderState(t, ctx, coreDB, pool.logger, sender, accounts.SerialiseV3(&account), 1)
		require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
			return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 1))
		}))
	}}
	change := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
	change.StateVersionId = 1
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NotContains(t, pool.byHash, string(txns.Txns[0].IDHash[:]), "the block used nonce 0")
	mt := pool.byHash[string(txns.Txns[1].IDHash[:])]
	require.NotNil(t, mt)
	require.Equal(t, PendingSubPool, mt.currentSubPool)
}

type failingOpenDB struct {
	kv.TemporalRoDB
	fail bool
}

func (db *failingOpenDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if db.fail {
		return nil, context.Canceled
	}
	return db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // the returned transaction is owned by the caller
}

func TestOnNewBlockReturnsReopenError(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	db := &failingOpenDB{TemporalRoDB: coreDB}
	pool._chainDB = db
	pool._stateCache = &commitBeforeViewCache{Cache: kvcache.NewLatestBatchCache(), commit: func() {
		require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
			return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 1))
		}))
		db.fail = true
	}}
	change := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
	change.StateVersionId = 1
	require.ErrorIs(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}), context.Canceled)
}

func TestAdmissionReadsStateCommittedBeforeView(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.stateVersion = 1
	pool._stateCache = &commitBeforeViewCache{Cache: kvcache.NewLatestBatchCache(), commit: func() {
		account := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
		writeTestSenderState(t, ctx, coreDB, pool.logger, sender, accounts.SerialiseV3(&account), 1)
		require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
			return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 1))
		}))
	}}
	txn := newTestTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash = txn.Txn.Hash()
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooLow}, reasons, "the committed block used nonce 0")
}

type commitOnSecondOpenDB struct {
	kv.TemporalRoDB
	opens  int
	commit func()
}

func (db *commitOnSecondOpenDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if db.opens++; db.opens == 2 {
		db.commit()
	}
	return db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // the returned transaction is owned by the caller
}

// A cache that serves only the announced accounts reads code and storage from the
// committed snapshot, so a newer commit would pair the announced account with newer code.
func TestBatchOnlyBlockStateRejectsNewerCommit(t *testing.T) {
	ctx, _, _, coreDB, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 2))
	}))
	for _, incomplete := range []bool{false, true} {
		tx, err := beginBlockState(ctx, coreDB, &remoteproto.StateChangeBatch{StateVersionId: 1, StateChangesIncomplete: incomplete}, true)
		if err == nil {
			tx.Rollback()
		}
		require.ErrorIs(t, err, errStateViewSuperseded, "incomplete=%v", incomplete)
	}
}

// overlayCache serves the sender's account from a newer block than the database
// snapshot, as an in-process cache does while execution is ahead of the pool.
type overlayCache struct {
	kvcache.Cache
	address common.Address
	account []byte
}

type overlayView struct {
	kvcache.CacheView
	address common.Address
	account []byte
}

func (c *overlayCache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	view, err := c.Cache.View(ctx, tx)
	if err != nil {
		return nil, err
	}
	return &overlayView{CacheView: view, address: c.address, account: c.account}, nil
}

func (v *overlayView) Get(k []byte) ([]byte, error) {
	if bytes.Equal(k, v.address[:]) {
		return v.account, nil
	}
	return v.CacheView.Get(k)
}

func TestIncompleteBatchReadsOnlyCommittedState(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	committed := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	writeTestSenderState(t, ctx, coreDB, pool.logger, sender, accounts.SerialiseV3(&committed), 1)
	require.NoError(t, coreDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, 1))
	}))
	txn := newTestTxnSlot(1, 0, 1, 2, 100_000)
	txn.IDHash = txn.Txn.Hash()
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	newer := committed
	newer.Nonce = 5
	pool._stateCache = &overlayCache{Cache: kvcache.NewLatestBatchCache(), address: sender, account: accounts.SerialiseV3(&newer)}
	change := newBlockChangeForAccounts(common.Hash{1}, 0)
	change.StateVersionId = 1
	change.StateChangesIncomplete = true
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Contains(t, pool.byHash, string(txn.IDHash[:]), "the committed state at the announced version has nonce 1")
}
