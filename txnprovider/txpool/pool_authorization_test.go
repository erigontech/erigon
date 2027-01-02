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
	"errors"
	"net"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/remotedb"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

type authorizationReadProbe struct {
	types.Transaction
	pool       *TxPool
	reads      int
	onUnlocked func()
}

func (p *authorizationReadProbe) GetAuthorizations() []types.Authorization {
	p.reads++
	if p.onUnlocked != nil && p.pool.lock.TryLock() {
		p.pool.lock.Unlock()
		callback := p.onUnlocked
		p.onUnlocked = nil
		callback()
	}
	return p.Transaction.GetAuthorizations()
}

func TestAuthorizationRecoveryRemoteDB(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	remoteproto.RegisterKVServer(server, remotedbserver.NewKvServer(ctx, coreDB, nil, nil, pool.logger))
	t.Cleanup(server.Stop)
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Error(err)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	remoteDB, err := remotedb.NewRemote(gointerfaces.VersionFromProto(remotedbserver.KvServiceAPIVersion), pool.logger, remoteproto.NewKVClient(conn)).Open()
	require.NoError(t, err)
	pool._chainDB = remoteDB

	for nonce := range uint64(2) {
		txn := newTestSetCodeTxnSlot(nonce, 0, 1, 2, 100_000)
		txn.IDHash[0] = byte(nonce + 1)
		var slots TxnSlots
		slots.Append(txn, sender[:], true)
		require.NotPanics(t, func() {
			reasons, err := pool.AddLocalTxns(ctx, slots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
		})
	}
}

func TestLocalAuthorizationRecoveryReleasesPoolLock(t *testing.T) {
	ctx, pool, db, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 0, 0, 100_000)
	txn.IDHash[0] = 1
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var unlocked bool
	txn.Txn = &authorizationReadProbe{Transaction: txn.Txn, pool: pool, onUnlocked: func() {
		unlocked = true
	}}
	var slots TxnSlots
	slots.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidAuthorizationNonce}, reasons)
	require.True(t, unlocked, "authorization recovery must not hold the pool lock")
	dbTx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer dbTx.Rollback()
	known, err := pool.IdHashKnown(dbTx, txn.IDHash[:])
	require.NoError(t, err)
	require.True(t, known, "an invalid self-authorization nonce must be remembered before the next parse")
}

func TestAuthorizationRecoveryRevalidatesBalance(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	txn.Txn = &authorizationReadProbe{Transaction: txn.Txn, pool: pool, onUnlocked: func() {
		// Apply the balance change after prechecks and before admission resumes.
		account := accounts.Account{CodeHash: accounts.EmptyCodeHash}
		encoded := accounts.SerialiseV3(&account)
		writeTestSenderState(t, ctx, coreDB, pool.logger, sender, encoded, 1)
		change := &remoteproto.StateChangeBatch{
			StateVersionId:      1,
			PendingBlockBaseFee: 1,
			BlockGasLimit:       1_000_000,
			ChangeBatch: []*remoteproto.StateChange{{
				BlockHeight: 1,
				BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(sender),
					Data:    encoded,
				}},
			}},
		}
		require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}}
	var slots TxnSlots
	slots.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InsufficientFunds}, reasons)
	require.Equal(t, []AuthAndNonce{{crypto.PubkeyToAddress(key.PublicKey), 0}}, txn.AuthAndNonces,
		"the transaction must pass prechecks and complete recovery")
	require.Empty(t, pool.byHash)
	require.Empty(t, pool.auths)
}

type stateViewProbe struct {
	kvcache.Cache
	views  int
	onView func()
}

func (c *stateViewProbe) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	c.views++
	view, err := c.Cache.View(ctx, tx)
	if err == nil && c.onView != nil {
		callback := c.onView
		c.onView = nil
		callback()
	}
	return view, err
}

func TestAuthorizationRecoveryReopensStaleView(t *testing.T) {
	for _, tc := range []struct {
		name    string
		nonce   uint64
		balance uint64
		reason  txpoolcfg.DiscardReason
	}{
		{"balance", 0, 0, txpoolcfg.InsufficientFunds},
		{"nonce", 1, common.Ether, txpoolcfg.NonceTooLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			cache := &stateViewProbe{Cache: pool._stateCache}
			pool._stateCache = cache
			height := pool.lastSeenBlock.Load()
			txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
			txn.IDHash[0] = 1
			changed := false
			txn.Txn = &authorizationReadProbe{Transaction: txn.Txn, pool: pool, onUnlocked: func() {
				cache.onView = func() {
					require.True(t, pool.lock.TryLock(), "opening a state view must not hold the pool lock")
					pool.lock.Unlock()
					account := accounts.Account{Nonce: tc.nonce, Balance: *uint256.NewInt(tc.balance), CodeHash: accounts.EmptyCodeHash}
					encoded := accounts.SerialiseV3(&account)
					writeTestSenderState(t, ctx, coreDB, pool.logger, sender, encoded, 1)
					change := &remoteproto.StateChangeBatch{
						StateVersionId:      1,
						PendingBlockBaseFee: 1,
						BlockGasLimit:       1_000_000,
						ChangeBatch: []*remoteproto.StateChange{{
							// State changes at the same height must also invalidate the read view.
							BlockHeight: height,
							BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
							Changes: []*remoteproto.AccountChange{{
								Action:  remoteproto.Action_UPSERT,
								Address: gointerfaces.ConvertAddressToH160(sender),
								Data:    encoded,
							}},
						}},
					}
					require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
					changed = true
				}
			}}
			var slots TxnSlots
			slots.Append(txn, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, slots)
			require.NoError(t, err)
			require.True(t, changed, "the block update must run after the final view opens")
			require.Equal(t, height, pool.lastSeenBlock.Load())
			require.NotNil(t, txn.AuthAndNonces, "recovery must complete before the block update")
			require.Equal(t, []txpoolcfg.DiscardReason{tc.reason}, reasons)
			require.Empty(t, pool.byHash)
		})
	}
}

func TestRemoteAuthorizationRecoveryReleasesPoolLock(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var unlocked bool
	txn.Txn = &authorizationReadProbe{Transaction: txn.Txn, pool: pool, onUnlocked: func() {
		unlocked = true
	}}
	var slots TxnSlots
	slots.Append(txn, sender[:], false)
	pool.AddRemoteTxns(ctx, slots, nil, nil)
	require.Empty(t, txn.AuthAndNonces, "enqueue must defer authorization recovery to batch processing")
	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Contains(t, pool.byHash, string(txn.IDHash[:]))
	require.True(t, unlocked, "authorization recovery must not hold the pool lock")
}

func TestRejectedUnwindKeepsAuthorityReservation(t *testing.T) {
	ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(key.PublicKey)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	pooled := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	pooled.IDHash[0] = 1
	pooled.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var slots TxnSlots
	slots.Append(pooled, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	reservation := AuthAndNonce{authority, 0}
	owner := authHolder(t, pool, reservation)
	require.NotNil(t, owner)

	rejected := newTestSetCodeTxnSlot(1, 0, 1, 2, 100_000)
	rejected.IDHash[0] = 2
	rejected.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var unwind TxnSlots
	unwind.Append(rejected, sender[:], false)
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 1,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: 1,
			BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
		}},
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, unwind, TxnSlots{}, TxnSlots{}))
	require.Same(t, owner, authHolder(t, pool, reservation))
	require.Equal(t, pooled.AuthAndNonces, rejected.AuthAndNonces)
	dbTx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer dbTx.Rollback()
	known, err := pool.IdHashKnown(dbTx, rejected.IDHash[:])
	require.NoError(t, err)
	require.False(t, known, "a temporary unwind rejection must remain retryable")
}

func TestRejectedUnwindKeepsPooledTransaction(t *testing.T) {
	for _, kind := range []string{"regular", "blob"} {
		t.Run(kind, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pooled := newTestTxnSlot(0, 0, 10, 10, 100_000)
			pooled.IDHash[0] = 1
			var slots TxnSlots
			slots.Append(pooled, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, slots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			owner := pool.byHash[string(pooled.IDHash[:])]

			rejected := newTestTxnSlot(0, 0, 10, 10, 100_000)
			if kind == "blob" {
				rejected = newTestBlobTxnSlot(0, 0, 10, 10, 100_000)
				rejected.Txn.(*types.BlobTx).BlobVersionedHashes = []common.Hash{{1}}
			}
			rejected.IDHash[0] = 2
			var unwind TxnSlots
			unwind.Append(rejected, sender[:], false)
			err = pool.withLockedState(ctx, &unwind, func(view kvcache.CacheView) error {
				_, addErr := pool.addTxnsOnNewBlock(1, view, &remoteproto.StateChangeBatch{}, unwind, nil, 0)
				return addErr
			})
			require.NoError(t, err)
			require.Zero(t, pool.totalBlobsInPool.Load())
			require.Same(t, owner, pool.all.get(pooled.SenderID, pooled.Nonce))
			require.Same(t, owner, pool.byHash[string(pooled.IDHash[:])])
			require.Equal(t, 1, pool.pending.Len())
			require.NotContains(t, pool.byHash, string(rejected.IDHash[:]))
		})
	}
}

func TestAdmissionRejectionsRemainRetryable(t *testing.T) {
	for _, reason := range []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved, txpoolcfg.NotReplaced} {
		t.Run(reason.String(), func(t *testing.T) {
			ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pooled := newTestTxnSlot(0, 0, 10, 10, 100_000)
			retry := newTestTxnSlot(0, 0, 10, 10, 100_000)
			if reason == txpoolcfg.ErrAuthorityReserved {
				pooled = newTestSetCodeTxnSlot(0, 0, 10, 10, 100_000)
				retry = newTestSetCodeTxnSlot(1, 0, 10, 10, 100_000)
				pooled.AuthAndNonces = []AuthAndNonce{{common.Address{2}, 0}}
				retry.AuthAndNonces = pooled.AuthAndNonces
			}
			pooled.IDHash[0], retry.IDHash[0] = 1, 2
			var slots TxnSlots
			slots.Append(pooled, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, slots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			var retrySlots TxnSlots
			retrySlots.Append(retry, sender[:], true)
			reasons, err = pool.AddLocalTxns(ctx, retrySlots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{reason}, reasons)
			require.NotContains(t, pool.byHash, string(retry.IDHash[:]))

			pool.lock.Lock()
			owner := pool.byHash[string(pooled.IDHash[:])]
			pool.removeFromSubPool(owner, "test")
			pool.discardLocked(owner, txpoolcfg.Mined)
			pool.lock.Unlock()

			dbTx, err := db.BeginRo(ctx)
			require.NoError(t, err)
			defer dbTx.Rollback()
			known, err := pool.IdHashKnown(dbTx, retry.IDHash[:])
			require.NoError(t, err)
			require.False(t, known, "a temporary rejection must not prevent resubmission")
			reasons, err = pool.AddLocalTxns(ctx, retrySlots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			require.Contains(t, pool.byHash, string(retry.IDHash[:]))
		})
	}
}

func TestSetCodeAuthorizationChainIDs(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	keyA, err := crypto.GenerateKey()
	require.NoError(t, err)
	keyB, err := crypto.GenerateKey()
	require.NoError(t, err)
	authA, err := types.SignAuthorization(keyA, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	authB, err := types.SignAuthorization(keyB, uint256.Int{}, common.Address{2}, 3)
	require.NoError(t, err)
	foreign, err := types.SignAuthorization(keyA, *uint256.NewInt(2), common.Address{2}, 1)
	require.NoError(t, err)
	large, err := types.SignAuthorization(keyA, *new(uint256.Int).SetAllOne(), common.Address{2}, 2)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 200_000)
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{authA, {}, foreign, large, authB}
	var slots TxnSlots
	slots.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	expected := []AuthAndNonce{{crypto.PubkeyToAddress(keyA.PublicKey), 0}, {crypto.PubkeyToAddress(keyB.PublicKey), 3}}
	require.Equal(t, expected, txn.AuthAndNonces)
	require.Len(t, pool.auths, len(expected))
	for _, a := range expected {
		require.Same(t, pool.byHash[string(txn.IDHash[:])], authHolder(t, pool, a))
	}
}

func TestRemoteAuthorizationRecoveryPreservesQueue(t *testing.T) {
	ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	later := newTestTxnSlot(1, 0, 1, 2, 21_000)
	later.IDHash[0] = 2
	peer := PeerID(gointerfaces.ConvertHashToH512([64]byte{2}))
	dbTx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer dbTx.Rollback()
	txn.Txn = &authorizationReadProbe{Transaction: txn.Txn, pool: pool, onUnlocked: func() {
		known, err := pool.IdHashKnown(dbTx, txn.IDHash[:])
		require.NoError(t, err)
		require.True(t, known, "a transaction being recovered must remain known")
		var arrivals TxnSlots
		arrivals.Append(txn, sender[:], false)
		arrivals.Append(later, sender[:], false)
		pool.AddRemoteTxns(ctx, arrivals, peer, nil)
	}}
	var slots TxnSlots
	slots.Append(txn, sender[:], false)
	pool.AddRemoteTxns(ctx, slots, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Contains(t, pool.byHash, string(txn.IDHash[:]))
	require.NotContains(t, pool.byHash, string(later.IDHash[:]))
	require.Equal(t, []*TxnSlot{later}, pool.unprocessedRemoteTxns.Txns)
	require.Equal(t, map[string]*TxnSlot{string(later.IDHash[:]): later}, pool.unprocessedRemoteByHash)
	require.Len(t, pool.unprocessedRemotePeers, 1)
	require.Equal(t, peer, pool.unprocessedRemotePeers[0].peerID)
	require.True(t, pool.hasUnprocessedRemoteTxns.Load())
	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Contains(t, pool.byHash, string(later.IDHash[:]))
	require.Empty(t, pool.unprocessedRemoteTxns.Txns)
	require.Empty(t, pool.unprocessedRemoteByHash)
	require.Empty(t, pool.unprocessedRemotePeers)
	require.False(t, pool.hasUnprocessedRemoteTxns.Load())
}

type failSecondTemporalReadDB struct {
	kv.TemporalRoDB
	reads int
	err   error
}

func (db *failSecondTemporalReadDB) ViewTemporal(ctx context.Context, f func(kv.TemporalTx) error) error {
	db.reads++
	if db.reads == 2 {
		return db.err
	}
	return db.TemporalRoDB.ViewTemporal(ctx, f)
}

func TestRemoteAuthorizationRecoveryKeepsQueueOnError(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)
	readErr := errors.New("state read failed")
	pool._chainDB = &failSecondTemporalReadDB{TemporalRoDB: coreDB, err: readErr}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var slots TxnSlots
	slots.Append(txn, sender[:], false)
	peer := PeerID(gointerfaces.ConvertHashToH512([64]byte{1}))
	sentry := sentryproto.NewMockSentryClient(gomock.NewController(t))
	pool.AddRemoteTxns(ctx, slots, peer, sentry)

	require.ErrorIs(t, pool.processRemoteTxns(ctx), readErr)
	require.Equal(t, []AuthAndNonce{{crypto.PubkeyToAddress(key.PublicKey), 0}}, txn.AuthAndNonces,
		"recovery must finish before the failed state read")
	require.Empty(t, pool.byHash)
	require.Empty(t, pool.auths)
	require.Equal(t, slots, *pool.unprocessedRemoteTxns)
	require.Equal(t, map[string]*TxnSlot{string(txn.IDHash[:]): txn}, pool.unprocessedRemoteByHash)
	require.Equal(t, []remoteSource{{peerID: peer, sentry: sentry}}, pool.unprocessedRemotePeers)
	require.True(t, pool.hasUnprocessedRemoteTxns.Load())

	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Contains(t, pool.byHash, string(txn.IDHash[:]))
	require.Same(t, pool.byHash[string(txn.IDHash[:])], authHolder(t, pool, txn.AuthAndNonces[0]))
	require.Empty(t, pool.unprocessedRemoteTxns.Txns)
	require.Empty(t, pool.unprocessedRemoteTxns.Senders)
	require.Empty(t, pool.unprocessedRemoteTxns.IsLocal)
	require.Empty(t, pool.unprocessedRemoteByHash)
	require.Empty(t, pool.unprocessedRemotePeers)
	require.False(t, pool.hasUnprocessedRemoteTxns.Load())
}

func TestSetCodeChecksReservationBeforeLaterSenderPenalty(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t)
	holderSender, candidateSender := common.Address{1}, common.Address{3}
	change := newBlockChangeForAccounts(common.Hash{1}, 0, holderSender, candidateSender)
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.AccountSlots = 1

	holder, auth := newTestSetCodeWithAuthorization(t, pool.chainID, 1)
	reasons := submitRemoteTxns(t, pool, holderSender, newTestSenderTxnSlot(t, holderSender, 0), holder)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Contains(t, pool.auths, auth)

	candidate := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	candidate.Txn.(*types.SetCodeTransaction).Authorizations = holder.Txn.GetAuthorizations()
	var batch TxnSlots
	batch.Append(encodeRemoteTxn(t, candidate), candidateSender[:], false)
	batch.Append(newTestSenderTxnSlot(t, holderSender, 2), holderSender[:], false)
	pool.AddRemoteTxns(ctx, batch, nil, nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved, txpoolcfg.Spammer}, reasons)
	require.NotContains(t, pool.byHash, string(candidate.IDHash[:]))
	require.NotContains(t, pool.byHash, string(holder.IDHash[:]))
	require.NotContains(t, pool.auths, auth)
}

func TestAuthorizationRecoveryIsCached(t *testing.T) {
	pool := &TxPool{chainID: *uint256.NewInt(1)}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		auth types.Authorization
	}{
		{"valid", auth},
		{"invalid", types.Authorization{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
			txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{tc.auth}
			probe := &authorizationReadProbe{Transaction: txn.Txn}
			txn.Txn = probe
			pool.recoverAuthorizations(txn)
			pool.recoverAuthorizations(txn)
			require.Equal(t, 1, probe.reads, "authorization recovery must not repeat for the same transaction")
		})
	}
}

func authHolder(t *testing.T, pool *TxPool, a AuthAndNonce) *metaTxn {
	t.Helper()
	require.LessOrEqual(t, len(pool.auths[a]), 1)
	for mt := range pool.auths[a] {
		return mt
	}
	return nil
}

var testRetiredKeyCode = types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{19: 0x42}))

func announceAccountState(t *testing.T, pool *TxPool, height byte, direction remoteproto.Direction, addr common.Address, nonce uint64, code []byte) {
	t.Helper()
	change := newBlockChangeForAccounts(common.Hash{height}, nonce, addr)
	change.ChangeBatch[0].BlockHeight = uint64(height)
	change.ChangeBatch[0].Direction = direction
	if len(code) > 0 {
		account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.NewCode(code).Hash}
		announced := change.ChangeBatch[0].Changes[0]
		announced.Action = remoteproto.Action_UPSERT_CODE
		announced.Data = accounts.SerialiseV3(&account)
		announced.Code = code
	}
	require.NoError(t, pool.OnNewBlock(t.Context(), change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
}

func newTestAuthorization(t *testing.T, pool *TxPool, nonce uint64) (types.Authorization, common.Address) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, nonce)
	require.NoError(t, err)
	return auth, crypto.PubkeyToAddress(key.PublicKey)
}

func submitSetCode(t *testing.T, pool *TxPool, sender common.Address, tip uint64, auths ...types.Authorization) []txpoolcfg.DiscardReason {
	t.Helper()
	txn := newTestSetCodeTxnSlot(0, 0, tip, tip+1, 200_000)
	txn.Txn.(*types.SetCodeTransaction).Authorizations = auths
	return submitRemoteTxns(t, pool, sender, encodeRemoteTxn(t, txn))
}

func submitFrame(t *testing.T, pool *TxPool, sender common.Address, tip uint64) []txpoolcfg.DiscardReason {
	t.Helper()
	var txns TxnSlots
	txns.Append(framePoolSlot(t, sender, tip, tip+1), sender[:], true)
	reasons, err := pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	return reasons
}

func TestSkippedAuthorizationDoesNotReserveNonce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nonce uint64
		code  []byte
	}{
		{name: "retired key", code: testRetiredKeyCode},
		{name: "contract code", code: []byte{0x60, 0x00}},
		{name: "spent nonce", nonce: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pool, sender := framePoolEnv(t)
			other := common.Address{3}
			announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, other, 0, nil)
			auth, authority := newTestAuthorization(t, pool, 0)
			announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, authority, tc.nonce, tc.code)

			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, other, 2, auth),
				"an authorization that execution skips must not block another transaction")
		})
	}
}

func TestRetiredAuthorityFrameIsAdmittedAtAuthorizedNonce(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testRetiredKeyCode)

	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitFrame(t, pool, authority, 1))
}

func TestOnlyApplicableAuthorizationReservesNonce(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	retiredAuth, retired := newTestAuthorization(t, pool, 0)
	activeAuth, active := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, retired, 0, testRetiredKeyCode)

	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, retiredAuth, activeAuth))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitFrame(t, pool, retired, 1))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved}, submitFrame(t, pool, active, 1))
}

func TestAuthorityReservationFollowsKeyRetirement(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	auth, authority := newTestAuthorization(t, pool, 0)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved}, submitFrame(t, pool, authority, 1))

	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testRetiredKeyCode)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitFrame(t, pool, authority, 1))
}

func TestAuthorityReservationFollowsReorgOfKeyRetirement(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	auth, authority := newTestAuthorization(t, pool, 0)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))

	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testRetiredKeyCode)
	announceAccountState(t, pool, 0, remoteproto.Direction_UNWIND, authority, 0, nil)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved}, submitFrame(t, pool, authority, 1))
}

func TestDiscardKeepsAuthorizationOfAnotherTransaction(t *testing.T) {
	for _, tc := range []struct {
		name           string
		replaceNewer   bool
		replacementTip uint64
	}{
		{name: "older holder leaves", replacementTip: 2},
		{name: "newer holder leaves", replaceNewer: true, replacementTip: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pool, sender := framePoolEnv(t)
			other := common.Address{3}
			announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, other, 0, nil)
			auth, authority := newTestAuthorization(t, pool, 0)
			announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, authority, 0, testRetiredKeyCode)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, other, 2, auth))

			leaving := sender
			if tc.replaceNewer {
				leaving = other
			}
			replacementAuth, _ := newTestAuthorization(t, pool, 0)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, leaving, tc.replacementTip, replacementAuth))
			announceAccountState(t, pool, 1, remoteproto.Direction_UNWIND, authority, 0, nil)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved}, submitFrame(t, pool, authority, 1))
		})
	}
}

func TestReplacementKeepsAuthorizationSharedWithAnotherTransaction(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	other := common.Address{3}
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, other, 0, nil)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, authority, 0, testRetiredKeyCode)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, other, 2, auth))

	announceAccountState(t, pool, 1, remoteproto.Direction_UNWIND, authority, 0, nil)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 3, auth),
		"a replacement may keep an authorization of the transaction it replaces")
}

type failingCodeCache struct {
	kvcache.Cache
	addr   common.Address
	err    error
	failAt int // the read of addr that fails, counted from 1; 0 fails every read
	reads  int
}

func (c *failingCodeCache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	view, err := c.Cache.View(ctx, tx)
	return &failingCodeView{CacheView: view, cache: c}, err
}

type failingCodeView struct {
	kvcache.CacheView
	cache *failingCodeCache
}

func (v *failingCodeView) GetCode(address []byte) ([]byte, error) {
	if common.BytesToAddress(address) == v.cache.addr {
		v.cache.reads++
		if v.cache.failAt == 0 || v.cache.failAt == v.cache.reads {
			return nil, v.cache.err
		}
	}
	return v.CacheView.GetCode(address)
}

func TestAuthorityReadErrorRejectsOnlyItsTransaction(t *testing.T) {
	ctx, pool, _, _, holder := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	plainSender, setCodeSender := common.Address{3}, common.Address{4}
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, plainSender, 0, nil)
	announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, setCodeSender, 0, nil)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 3, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, holder, 1, auth))
	pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority, err: errors.New("code read failed")}

	plain := newTestSenderTxnSlot(t, plainSender, 0)
	setCode := newTestSetCodeTxnSlot(0, 0, 2, 3, 200_000)
	setCode.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	var batch TxnSlots
	batch.Append(plain, plainSender[:], false)
	batch.Append(encodeRemoteTxn(t, setCode), setCodeSender[:], false)
	pool.AddRemoteTxns(ctx, batch, nil, nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.ErrGetSenderInfo}, reasons)
	require.Equal(t, PendingSubPool, pool.byHash[string(plain.IDHash[:])].currentSubPool)
	require.NotContains(t, pool.byHash, string(setCode.IDHash[:]))
}

func TestFromDBKeepsRowWhenAuthorityReadFails(t *testing.T) {
	ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	other := common.Address{3}
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, other, 0, nil)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)

	hashes := map[common.Address]common.Hash{}
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		for tip, from := range []common.Address{sender, other} {
			txn := newTestSetCodeTxnSlot(0, 0, uint64(tip+1), uint64(tip+2), 200_000)
			txn.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
			encodeRemoteTxn(t, txn)
			hashes[from] = txn.IDHash
			if err := tx.Put(kv.PoolTransaction, txn.IDHash[:], append(from[:], txn.Rlp...)); err != nil {
				return err
			}
		}
		return nil
	}))
	pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority, err: errors.New("code read failed")}

	require.NoError(t, pool.fromDB(ctx))
	require.Len(t, pool.byHash, 1, "the second holder of the authorization needs the authority's code")
	_, err := pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		for from, hash := range hashes {
			has, err := tx.Has(kv.PoolTransaction, hash[:])
			require.NoError(t, err)
			require.True(t, has, "row of sender %x", from)
			_, known := pool.senders.getID(from)
			pooled := pool.byHash[string(hash[:])] != nil
			require.Equal(t, pooled, known, "only a sender with a pooled transaction keeps its ID")
			known, err = pool.IdHashKnown(tx, hash[:])
			require.NoError(t, err)
			require.Equal(t, pooled, known, "peers must be able to send the transaction that was not restored")
		}
		return nil
	}))
}

func TestFromDBKeepsFrameRowWhenAuthorityReadFails(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))

	frame := framePoolSlot(t, authority, 1, 2)
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, frame.IDHash[:], append(authority[:], frame.Rlp...))
	}))
	pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority, err: errors.New("code read failed")}

	require.NoError(t, pool.fromDB(ctx))
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	_, known := pool.senders.getID(authority)
	require.False(t, known, "a sender without a pooled transaction must not keep its ID")
	_, err := pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		has, err := tx.Has(kv.PoolTransaction, frame.IDHash[:])
		require.NoError(t, err)
		require.True(t, has)
		known, err := pool.IdHashKnown(tx, frame.IDHash[:])
		require.NoError(t, err)
		require.False(t, known, "peers must be able to send the transaction that was not restored")
		return nil
	}))
}

func TestUnwindDropsOnlyTxnWhoseAuthorityReadFails(t *testing.T) {
	for name, frame := range map[string]bool{"ordinary": false, "frame": true} {
		t.Run(name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			if frame {
				ctx, pool, sender = framePoolEnv(t)
				pool.chainID.SetUint64(1)
			}
			auth, authority := newTestAuthorization(t, pool, 0)
			announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
			pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority, err: errors.New("code read failed")}

			txn := newTestSenderTxnSlot(t, authority, 0)
			if frame {
				txn = framePoolSlot(t, authority, 1, 2)
			}
			var unwound TxnSlots
			unwound.Append(txn, authority[:], false)
			change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
			change.ChangeBatch[0].BlockHeight = 2
			require.NoError(t, pool.OnNewBlock(ctx, change, unwound, TxnSlots{}, TxnSlots{}),
				"one unreadable authority must not stop the block update")
			require.NotContains(t, pool.byHash, string(txn.IDHash[:]))

			_, err := pool.flush(ctx)
			require.NoError(t, err)
			_, known := pool.senders.getID(authority)
			require.False(t, known, "flush must release the sender ID of the dropped transaction")
		})
	}
}

func TestAuthorityWithMissingCodeRejectsOnlyItsTransaction(t *testing.T) {
	_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	other := common.Address{3}
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, other, 0, nil)
	auth, authority := newTestAuthorization(t, pool, 0)
	announceAccountState(t, pool, 2, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
	pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority}

	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrGetSenderInfo}, submitSetCode(t, pool, other, 2, auth))
}

func TestUnwoundFrameReadErrorKeepsSenderIDForLaterTxn(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	auth, authority := newTestAuthorization(t, pool, 1)
	announceAccountState(t, pool, 1, remoteproto.Direction_FORWARD, authority, 0, testDelegation.Bytes)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitSetCode(t, pool, sender, 1, auth))
	// The first read of the authority's code validates the ordinary transaction, the second checks the frame.
	pool._stateCache = &failingCodeCache{Cache: pool._stateCache, addr: authority, err: errors.New("code read failed"), failAt: 2}

	frame, ordinary := framePoolSlotWithNonce(t, authority, 1, 1, 2), newTestSenderTxnSlot(t, authority, 0)
	var unwound TxnSlots
	unwound.Append(ordinary, authority[:], false)
	unwound.Append(frame, authority[:], false)
	change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
	change.ChangeBatch[0].BlockHeight = 2
	require.NoError(t, pool.OnNewBlock(ctx, change, unwound, TxnSlots{}, TxnSlots{}))

	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Contains(t, pool.byHash, string(ordinary.IDHash[:]), "the sender ID must stay valid for the sender's other unwound transaction")
}
