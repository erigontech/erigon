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
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func seedBlobKZGTestPool(t testing.TB, ctx context.Context) *TxPool {
	t.Helper()
	ch := make(chan Announcements, 5)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Cancun"],
		nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)

	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee:  200_000,
		BlockGasLimit:        30_000_000,
		PendingBlobFeePerGas: 100_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: gointerfaces.ConvertHashToH256([32]byte{})},
		},
	}
	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	var addr [20]byte
	for i := uint8(1); i <= 4; i++ {
		addr[0] = i
		change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes,
			&remoteproto.AccountChange{
				Action:  remoteproto.Action_UPSERT,
				Address: gointerfaces.ConvertAddressToH160(addr),
				Data:    v,
			})
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	return pool
}

func makeBlobSlot(idHashByte byte, breakKZG bool) TxnSlot {
	s := makeBlobTxn()
	s.IDHash[0] = idHashByte
	s.Nonce = 0
	s.Txn.(*types.BlobTx).Nonce = 0
	if breakKZG {
		// Mutate a low-order byte of an interior scalar: the commit→versioned-hash
		// check still passes, but the proof's pairing check fails.
		s.BlobBundles[0].Blob[31] ^= 0x01
	}
	return s
}

// prepareTxns must stop verifying subsequent blob txns from a remote peer
// once one fails KZG verify; local txns keep per-tx semantics.
func TestPrepareTxnsBlobKZGShortCircuit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	peer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{0x41})}

	t.Run("remote short-circuits after first KZG failure", func(t *testing.T) {
		var slots TxnSlots
		s0 := makeBlobSlot(0x10, true)
		s1 := makeBlobSlot(0x11, true)
		a0, a1 := [20]byte{1}, [20]byte{2}
		slots.Append(&s0, a0[:], false)
		slots.Append(&s1, a1[:], false)

		reasons := prepareTxnReasons(t, pool, slots, []remoteSource{peer, peer})
		assert.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons,
			"txn[1] should not have been verified")
	})

	t.Run("remote without sources short-circuits after first KZG failure", func(t *testing.T) {
		var slots TxnSlots
		s0 := makeBlobSlot(0x30, true)
		s1 := makeBlobSlot(0x31, true)
		a0, a1 := [20]byte{1}, [20]byte{2}
		slots.Append(&s0, a0[:], false)
		slots.Append(&s1, a1[:], false)

		reasons := prepareTxnReasons(t, pool, slots, nil)
		assert.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons,
			"txn[1] should not have been verified")
	})

	t.Run("local keeps per-tx semantics", func(t *testing.T) {
		var slots TxnSlots
		s0 := makeBlobSlot(0x20, true)
		s1 := makeBlobSlot(0x21, true)
		a0, a1 := [20]byte{3}, [20]byte{4}
		slots.Append(&s0, a0[:], true)
		slots.Append(&s1, a1[:], true)

		reasons := prepareTxnReasons(t, pool, slots, nil)
		assert.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.UnmatchedBlobTxExt}, reasons)
	})
}

// processRemoteTxns must kick the originating devp2p peer when its blob txn
// fails KZG verify, so the attacker is disconnected rather than allowed to
// keep flooding bad batches.
func TestProcessRemoteTxnsKicksKZGOffender(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctrl := gomock.NewController(t)

	attackerPeerID := gointerfaces.ConvertHashToH512([64]byte{0x41, 0x42, 0x43})

	kicked := make(chan struct{}, 1)
	sentryServer := sentryproto.NewMockSentryServer(ctrl)
	sentryServer.EXPECT().
		PenalizePeer(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *sentryproto.PenalizePeerRequest) (*emptypb.Empty, error) {
			assert.Equal(t, sentryproto.PenaltyKind_Kick, req.Penalty)
			assert.Equal(t, attackerPeerID, req.PeerId)
			kicked <- struct{}{}
			return &emptypb.Empty{}, nil
		}).
		Times(1)
	sentryClient, err := direct.NewSentryClientDirect(direct.ETH68, NewMockSentry(ctx, sentryServer))
	require.NoError(t, err)

	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))

	var slots TxnSlots
	bad := makeBlobSlot(0x30, true)
	good := makeBlobSlot(0x31, false)
	a0, a1 := [20]byte{1}, [20]byte{2}
	slots.Append(&bad, a0[:], false)
	slots.Append(&good, a1[:], false)

	pool.AddRemoteTxns(ctx, slots, attackerPeerID, sentryClient)
	require.NoError(t, pool.processRemoteTxns(ctx))

	// kickKZGOffenders fires PenalizePeer in a goroutine; wait for it.
	select {
	case <-kicked:
	case <-time.After(5 * time.Second):
		t.Fatal("PenalizePeer was not called within 5s")
	}
}

func TestProcessRemoteTxnsKZGOffenderDoesNotDropOtherPeersTxns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ctrl := gomock.NewController(t)

	attackerPeerID := gointerfaces.ConvertHashToH512([64]byte{0x41})
	honestPeerID := gointerfaces.ConvertHashToH512([64]byte{0x42})

	kicked := make(chan struct{}, 1)
	sentryServer := sentryproto.NewMockSentryServer(ctrl)
	sentryServer.EXPECT().
		PenalizePeer(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *sentryproto.PenalizePeerRequest) (*emptypb.Empty, error) {
			assert.Equal(t, attackerPeerID, req.PeerId)
			kicked <- struct{}{}
			return &emptypb.Empty{}, nil
		}).
		Times(1)
	sentryClient, err := direct.NewSentryClientDirect(direct.ETH68, NewMockSentry(ctx, sentryServer))
	require.NoError(t, err)

	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))

	bad := makeBlobSlot(0x50, true)
	good := makeBlobSlot(0x51, false)
	trailing := makeBlobSlot(0x52, false)
	a0, a1, a2 := [20]byte{1}, [20]byte{2}, [20]byte{3}

	var fromAttacker TxnSlots
	fromAttacker.Append(&bad, a0[:], false)
	badPeerFrame := framePoolSlot(t, common.Address(a0), 300_000, 300_000)
	fromAttacker.Append(badPeerFrame, a0[:], false)
	pool.AddRemoteTxns(ctx, fromAttacker, attackerPeerID, sentryClient)

	var fromHonest TxnSlots
	honestFrame := framePoolSlot(t, common.Address(a1), 300_000, 300_000)
	fromHonest.Append(honestFrame, a1[:], false)
	fromHonest.Append(&good, a1[:], false)
	pool.AddRemoteTxns(ctx, fromHonest, honestPeerID, sentryClient)

	var trailingFromAttacker TxnSlots
	trailingFromAttacker.Append(&trailing, a2[:], false)
	pool.AddRemoteTxns(ctx, trailingFromAttacker, gointerfaces.ConvertHashToH512([64]byte{0x41}), sentryClient)

	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Len(t, pool.remoteFrames.ready, 1, "do not simulate frames from a peer whose KZG proof failed")
	queued := <-pool.remoteFrames.ready
	require.Same(t, honestFrame, queued.txn)
	require.Equal(t, PeerID(honestPeerID), queued.source.peerID)
	require.NotContains(t, pool.remoteFrames.pending, string(badPeerFrame.IDHash[:]))

	select {
	case <-kicked:
	case <-time.After(5 * time.Second):
		t.Fatal("PenalizePeer was not called within 5s")
	}

	pool.lock.Lock()
	defer pool.lock.Unlock()
	assert.NotContains(t, pool.byHash, string(bad.IDHash[:]))
	assert.Contains(t, pool.byHash, string(good.IDHash[:]), "valid txn from another peer must not be dropped")
	assert.NotContains(t, pool.byHash, string(trailing.IDHash[:]), "trailing txn from the KZG offender must be skipped")
}

func TestRemotePooledBlobCopyRequiresItsOwnSidecar(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	sender := common.Address{1}
	blob := makeBlobSlot(0x65, false)
	reasons := submitRemoteTxns(t, pool, sender, &blob)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	withoutSidecar := blob
	withoutSidecar.BlobBundles = nil
	reasons = submitRemoteTxns(t, pool, sender, &withoutSidecar)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnequalBlobTxExt}, reasons)
}

func TestRemoteKZGSkipPreservesAdmissionReasons(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	pool.cfg.AccountSlots = 1
	require.NoError(t, pool.start(ctx))
	a0, a1, a2 := [20]byte{1}, [20]byte{2}, [20]byte{3}

	goodBlob := makeBlobSlot(0x61, false)
	skipped := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	skipped.IDHash[0] = 0x62
	pooled := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	pooled.IDHash[0] = 0x60
	var local TxnSlots
	local.Append(&goodBlob, a0[:], true)
	local.Append(skipped, a1[:], true)
	local.Append(pooled, a2[:], true)
	reasons, err := pool.AddLocalTxns(ctx, local)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	extra := newTestTxnSlot(1, 0, 300_000, 300_000, 100_000)
	extra.IDHash[0] = 0x64
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, a1, extra))

	bad := makeBlobSlot(0x61, true)
	skippedCopy := *skipped
	var fromAttacker TxnSlots
	fromAttacker.Append(&bad, a0[:], false)
	fromAttacker.Append(&skippedCopy, a1[:], false)
	// This sender is over the limit, but a skipped input must not charge a penalty.
	overLimit := makeBlobSlot(0x65, false)
	fromAttacker.Append(&overLimit, a1[:], false)
	// The precheck already rejects SetCode before Prague.
	fromAttacker.Append(newTestSetCodeTxnSlot(1, 0, 300_000, 300_000, 100_000), a1[:], false)
	pool.AddRemoteTxns(ctx, fromAttacker, gointerfaces.ConvertHashToH512([64]byte{0x41}), nil)

	replacement := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	replacement.IDHash[0] = 0x63
	var fromHonest TxnSlots
	fromHonest.Append(replacement, a2[:], false)
	pool.AddRemoteTxns(ctx, fromHonest, gointerfaces.ConvertHashToH512([64]byte{0x42}), nil)

	reasons, err = pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.SkippedAfterKZGFailure,
		txpoolcfg.TypeNotActivated, txpoolcfg.NotReplaced,
	}, reasons)
	require.Contains(t, pool.byHash, string(extra.IDHash[:]))
	require.Same(t, &goodBlob, pool.byHash[string(bad.IDHash[:])].TxnSlot)
}

func TestBlobProofFailureAndPeerSkipSurvivePreparationRetry(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))

	deferred := makeBlobSlot(1, false)
	bad := makeBlobSlot(2, true)
	skipped := makeBlobSlot(3, false)
	// A peer's bad proof skips its later inputs. Put the deferred blob first
	// so raising the gas limit still triggers a retry.
	deferred.Txn.(*types.BlobTx).GasLimit = bad.GetGas() + 1
	raiseGasLimitAtAdmission(pool, deferred.GetGas())

	var batch TxnSlots
	for i, txn := range []*TxnSlot{&deferred, &bad, &skipped} {
		sender := common.Address{byte(i + 1)}
		batch.Append(txn, sender[:], false)
	}
	pool.AddRemoteTxns(ctx, batch, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.Success, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure,
	}, reasons)
	require.Contains(t, pool.byHash, string(deferred.IDHash[:]))
	require.NotContains(t, pool.byHash, string(bad.IDHash[:]))
	require.NotContains(t, pool.byHash, string(skipped.IDHash[:]))
}

func TestDeferredBlobProofFailureSkipsSetCodeRecovery(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t, testforks.Forks["Prague"])
	sender, penalized := common.Address{1}, common.Address{2}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender, penalized), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.AccountSlots = 1
	// Four remote entries leave enough for both penalties to remove half of what remains.
	var pooled []*TxnSlot
	for nonce := range uint64(4) {
		pooled = append(pooled, newTestSenderTxnSlot(t, penalized, nonce))
	}
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success},
		submitRemoteTxns(t, pool, penalized, pooled...))

	bad := makeBlobSlot(1, true)
	setCode := remoteSetCodeTxn(t, 0, 1)
	// Defer the blob and both SetCode inputs until admission raises the gas limit.
	bad.Txn.(*types.BlobTx).GasLimit = setCode.GetGas()
	raiseGasLimitAtAdmission(pool, setCode.GetGas())
	cache := &stateViewProbe{Cache: pool._stateCache}
	pool._stateCache = cache

	var firstPeer, otherPeer TxnSlots
	firstPeer.Append(newTestSenderTxnSlot(t, penalized, 4), penalized[:], false)
	firstPeer.Append(&bad, sender[:], false)
	firstPeer.Append(setCode, sender[:], false)
	pool.AddRemoteTxns(ctx, firstPeer, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	otherPeer.Append(newTestSenderTxnSlot(t, penalized, 5), penalized[:], false)
	otherPeer.Append(remoteSetCodeTxn(t, 1, 1), sender[:], false)
	pool.AddRemoteTxns(ctx, otherPeer, gointerfaces.ConvertHashToH512([64]byte{2}), nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.Spammer, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.Spammer, txpoolcfg.Success,
	}, reasons)
	require.Nil(t, setCode.AuthAndNonces, "a skipped input must not run signer recovery")
	require.Equal(t, 1, pool.all.count(pooled[0].SenderID), "both penalties must free their planned slots")
	require.LessOrEqual(t, cache.views, 3, "the failed proof cannot cancel an earlier penalty or another peer's penalty")
}

func blobPoolWithSenderOverAccountSlots(t *testing.T) (*TxPool, common.Address, *TxnSlot) {
	t.Helper()
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.AccountSlots = 1
	sender := common.Address{2}
	highest := newTestSenderTxnSlot(t, sender, 1)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success},
		submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), highest))
	return pool, sender, highest
}

func TestDeferredBlobProofFailureSkipsSenderPenalty(t *testing.T) {
	ctx := t.Context()
	pool, sender, highest := blobPoolWithSenderOverAccountSlots(t)
	bad, later := makeBlobSlot(0x61, true), makeBlobSlot(0x62, false)
	// Both blobs exceed the initial block gas limit. Once it rises, the first
	// needs proof verification and the second sender is already over its slot limit.
	limit := pool.blockGasLimit.Swap(bad.GetGas() - 1)
	onAdmissionView(pool, func() { pool.blockGasLimit.Store(limit) })
	var batch TxnSlots
	firstSender := common.Address{1}
	batch.Append(&bad, firstSender[:], false)
	batch.Append(&later, sender[:], false)
	pool.AddRemoteTxns(ctx, batch, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons)
	require.Contains(t, pool.byHash, string(highest.IDHash[:]), "a skipped input must not evict a transaction")
}

func TestPreparationResumesAfterSkippedSenderPenalty(t *testing.T) {
	ctx := t.Context()
	pool, penalized, highest := blobPoolWithSenderOverAccountSlots(t)
	sender := common.Address{1}
	first, independent := makeBlobSlot(1, false), makeBlobSlot(2, false)
	dependent := makeBlobSlot(3, false)
	dependent.Nonce = highest.Nonce
	dependent.Txn.(*types.BlobTx).Nonce = dependent.Nonce
	penalty := newTestSenderTxnSlot(t, penalized, 2)
	limit := max(first.GetGas(), penalty.GetGas())
	ordinary := encodeRemoteTxn(t, newTestTxnSlot(1, 0, 1, 2, limit+1))
	var slots TxnSlots
	slots.Append(&first, sender[:], false)
	slots.Append(penalty, penalized[:], false)
	slots.Append(&independent, sender[:], false)
	slots.Append(ordinary, sender[:], false)
	slots.Append(&dependent, penalized[:], false)
	peer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{1})}
	otherPeer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{2})}
	batch := newAdmissionBatch(slots, []remoteSource{peer, peer, otherPeer, otherPeer, otherPeer})
	skippedPenalty, dependentBlob := &batch.txns[1], &batch.txns[4]
	admit := func() error {
		return pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
			if err := pool.validateTxns(&batch, view); err != nil {
				return err
			}
			_, err := pool.addTxns(view, &batch, false)
			return err
		})
	}

	pool.blockGasLimit.Store(limit)
	require.ErrorIs(t, admit(), errPreparationRequired)
	require.NotEmpty(t, skippedPenalty.evictions)
	require.Equal(t, txpoolcfg.NotSet, dependentBlob.reason, "the planned eviction frees a slot for this blob")
	require.Equal(t, txpoolcfg.GasLimitTooHigh, batch.txns[3].reason)

	// The recorded sidecar failure cancels this peer's sender penalty. Only the
	// last blob needs the slot that the penalty would have freed.
	batch.txns[0].fixedReason = txpoolcfg.UnmatchedBlobTxExt
	batch.txns[0].needsPreparation = false
	pool.blockGasLimit.Store(ordinary.GetGas())
	require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
	require.True(t, dependentBlob.needsPreparation, "recheck the sender slot before verifying this blob")
	require.Contains(t, pool.byHash, string(highest.IDHash[:]))

	err := admit()
	require.Empty(t, skippedPenalty.evictions, "the skipped input must release its planned eviction")
	require.NotEqual(t, txpoolcfg.GasLimitTooHigh, batch.txns[3].reason, "the ordinary input now fits the block gas limit")
	if err != nil {
		require.ErrorIs(t, err, errPreparationRequired)
		require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
		err = admit()
	}
	require.NoError(t, err, "one retry must suffice to prepare the independent blob after the eviction is canceled")
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Spammer,
	}, batch.reasons())
	require.NotContains(t, pool.byHash, string(highest.IDHash[:]), "the last blob triggers its own sender penalty")
}

func TestSkippedSenderPenaltyDoesNotMakeLaterBlobEligible(t *testing.T) {
	for _, tc := range []struct {
		name            string
		deferFirstProof bool
	}{
		{"first proof fails during initial preparation", false},
		{"first proof fails on retry", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool, sender, highest := blobPoolWithSenderOverAccountSlots(t)
			first, skipped, last := makeBlobSlot(1, true), makeBlobSlot(2, false), makeBlobSlot(3, true)
			if tc.deferFirstProof {
				raiseGasLimitAtAdmission(pool, first.GetGas())
			}

			// A skipped input frees no sender slots. The sender limit must still
			// take precedence over the other peer's bad proof.
			otherSender := common.Address{1}
			var firstPeer, secondPeer TxnSlots
			firstPeer.Append(&first, otherSender[:], false)
			firstPeer.Append(&skipped, sender[:], false)
			secondPeer.Append(&last, sender[:], false)
			pool.AddRemoteTxns(ctx, firstPeer, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
			pool.AddRemoteTxns(ctx, secondPeer, gointerfaces.ConvertHashToH512([64]byte{2}), nil)

			reasons, err := pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			assert.Equal(t, []txpoolcfg.DiscardReason{
				txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.Spammer,
			}, reasons)
			assert.NotContains(t, pool.byHash, string(highest.IDHash[:]), "only the last input charges the sender penalty")
		})
	}
}

func TestSenderPenaltiesFreeBlobSlotsForLaterInput(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.AccountSlots = 2
	sender := common.Address{1}
	pooled := makeBlobSlot(1, false)
	pooled.Nonce = 2
	pooled.Txn.(*types.BlobTx).Nonce = pooled.Nonce
	submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), newTestSenderTxnSlot(t, sender, 1),
		&pooled, newTestSenderTxnSlot(t, sender, 3), newTestSenderTxnSlot(t, sender, 4))
	require.Len(t, pool.byHash, 5)
	pool.cfg.BlobSlots = pool.totalBlobsInPool.Load()
	pool.cfg.TotalBlobPoolLimit = pool.cfg.BlobSlots

	// The first penalty removes nonces 4 and 3. Only the second frees the blob
	// slots at nonce 2, both for this sender and for the pool as a whole.
	replacement := makeBlobSlot(2, false)
	replacement.Nonce = pooled.Nonce
	replacement.Txn.(*types.BlobTx).Nonce = replacement.Nonce
	reasons := submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 5), newTestSenderTxnSlot(t, sender, 6), &replacement)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
	require.NotContains(t, pool.byHash, string(pooled.IDHash[:]))
	require.Contains(t, pool.byHash, string(replacement.IDHash[:]))
	require.Len(t, pool.byHash, 3)
}

func addRemoteBlobBatch(t *testing.T, ctx context.Context, pool *TxPool, senders [][20]byte, nonces []uint64) {
	t.Helper()
	var slots TxnSlots
	for i := range senders {
		s := makeBlobSlot(0x70+byte(i), false)
		s.Nonce = nonces[i]
		s.Txn.(*types.BlobTx).Nonce = nonces[i]
		slots.Append(&s, senders[i][:], false)
	}
	pool.AddRemoteTxns(ctx, slots, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))
}

func TestRemoteBlobBatchRespectsSenderBlobSlots(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.BlobSlots = 4
	sender := [20]byte{1}

	addRemoteBlobBatch(t, ctx, pool, [][20]byte{sender, sender, sender, sender}, []uint64{0, 1, 2, 3})

	pool.lock.Lock()
	defer pool.lock.Unlock()
	require.Equal(t, pool.cfg.BlobSlots, pool.all.blobCount(pool.senders.senderIDs[sender]))
}

func TestRemoteBlobBatchRespectsTotalBlobPoolLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.TotalBlobPoolLimit = 4

	addRemoteBlobBatch(t, ctx, pool, [][20]byte{{1}, {2}, {3}, {4}}, []uint64{0, 0, 0, 0})

	require.Equal(t, pool.cfg.TotalBlobPoolLimit, pool.totalBlobsInPool.Load())
}

func TestRemoteBatchOfBlobReplacementsRespectsSenderBlobSlots(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.BlobSlots = 4
	sender := [20]byte{1}
	nonces := []uint64{0, 1, 2}

	var regular TxnSlots
	for _, nonce := range nonces {
		txn := newTestTxnSlot(nonce, 0, 1, 2, 21_000)
		txn.IDHash[0] = 0x50 + byte(nonce)
		regular.Append(txn, sender[:], false)
	}
	pool.AddRemoteTxns(ctx, regular, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))
	senderID := pool.senders.senderIDs[sender]
	require.Equal(t, len(nonces), pool.all.count(senderID))

	addRemoteBlobBatch(t, ctx, pool, [][20]byte{sender, sender, sender}, nonces)

	pool.lock.Lock()
	defer pool.lock.Unlock()
	require.Equal(t, pool.cfg.BlobSlots, pool.all.blobCount(senderID))
}

// A batch of fee bumps replaces blobs already counted in the pool, so it must pass even when
// the sender and the pool are at their blob limits.
func TestRemoteBatchOfBlobFeeBumpsCountsOnlyAddedBlobs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.BlobSlots = 4
	pool.cfg.TotalBlobPoolLimit = 4
	sender := [20]byte{1}
	nonces := []uint64{0, 1}
	addRemoteBlobBatch(t, ctx, pool, [][20]byte{sender, sender}, nonces)
	senderID := pool.senders.senderIDs[sender]
	require.Equal(t, len(nonces), pool.all.count(senderID))

	var bumps TxnSlots
	for i, nonce := range nonces {
		s := makeBlobSlot(0x90+byte(i), false)
		s.Nonce = nonce
		bt := s.Txn.(*types.BlobTx)
		bt.Nonce = nonce
		bt.TipCap.Mul(&bt.TipCap, uint256.NewInt(2))
		bt.FeeCap.Mul(&bt.FeeCap, uint256.NewInt(2))
		bt.MaxFeePerBlobGas.Mul(&bt.MaxFeePerBlobGas, uint256.NewInt(2))
		bumps.Append(&s, sender[:], false)
	}
	pool.AddRemoteTxns(ctx, bumps, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))

	pool.lock.Lock()
	defer pool.lock.Unlock()
	for i, nonce := range nonces {
		mt := pool.all.get(senderID, nonce)
		require.NotNil(t, mt, "nonce %d", nonce)
		require.Equal(t, byte(0x90+i), mt.TxnSlot.IDHash[0], "nonce %d was not replaced", nonce)
	}
}

func TestBlobPoolLimitsCheckedBeforeKZG(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limit  func(cfg *txpoolcfg.Config)
		reason txpoolcfg.DiscardReason
	}{
		{"total", func(cfg *txpoolcfg.Config) { cfg.TotalBlobPoolLimit = 0 }, txpoolcfg.BlobPoolOverflow},
		{"per-sender", func(cfg *txpoolcfg.Config) { cfg.BlobSlots = 0 }, txpoolcfg.BlobSlotsOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			tc.limit(&pool.cfg)

			bad := makeBlobSlot(0x80, true)
			second := makeBlobSlot(0x81, true)
			a0 := [20]byte{1}
			var slots TxnSlots
			slots.Append(&bad, a0[:], false)
			slots.Append(&second, a0[:], false)
			batch, err := pool.prepareTxns(ctx, slots, nil)
			require.NoError(t, err)
			require.NoError(t, pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
				return pool.validateTxns(&batch, view)
			}), "both inputs can be rejected before proof verification")
			pool.AddRemoteTxns(ctx, slots, nil, nil)

			reasons, err := pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.reason, tc.reason}, reasons)
		})
	}
}

func TestPooledBlobProofFormatAfterOsaka(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	blob := makeBlobSlot(0x51, false)
	var txns TxnSlots
	sender := common.Address{1}
	txns.Append(&blob, sender[:], false)
	reasons, err := pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	// The copy can match the pooled legacy sidecar during preparation, then
	// reach admission after the network has switched to cell proofs.
	onAdmissionView(pool, func() { pool.osakaTime = common.NewUint64(0) })
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)

	// A pooled copy's bad proof still counts when its fee is below the remote minimum.
	pool.cfg.MinFeeCap = blob.GetFeeCap().Uint64() + 1
	next := encodeRemoteTxn(t, newTestTxnSlot(1, 0, 300_000, 300_000, 100_000))
	txns.Append(next, sender[:], false)
	pool.AddRemoteTxns(ctx, txns, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	reasons, err = pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons)
}

func TestQueuedRemoteBlobIsDuplicateAfterLocalAdmission(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	sender := common.Address{1}
	blob := makeBlobSlot(0x52, false)
	pool.cfg.MinFeeCap = blob.GetFeeCap().Uint64() + 1

	remoteCopy := blob
	var remote, local TxnSlots
	remote.Append(&remoteCopy, sender[:], false)
	pool.AddRemoteTxns(ctx, remote, nil, nil)
	local.Append(&blob, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, local)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	reasons, err = pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, reasons)
}

func badCopyOfPooledBlob(t *testing.T, pool *TxPool, sender common.Address, id byte) *TxnSlot {
	t.Helper()
	original := makeBlobSlot(id, false)
	original.Txn.(*types.BlobTx).GasLimit = 200_000
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, &original))
	bad := makeBlobSlot(id, true)
	bad.Txn = original.Txn
	return &bad
}

func TestPooledProofStopsPreparationForItsPeer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		underpriced bool
	}{
		{"eligible", false},
		{"below remote minimum", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			pool.pragueTime = common.NewUint64(0)
			var copies TxnSlots
			for i := byte(1); i <= 2; i++ {
				sender := common.Address{i}
				copies.Append(badCopyOfPooledBlob(t, pool, sender, i), sender[:], false)
			}
			if tc.underpriced {
				pool.cfg.MinFeeCap = copies.Txns[0].GetFeeCap().Uint64() + 1
			}

			sender := common.Address{3}
			next := newTestSetCodeTxnSlot(0, 0, 1, pool.cfg.MinFeeCap+1, 100_000)
			copies.Append(next, sender[:], false)
			peer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{1})}
			batch, err := pool.prepareTxns(ctx, copies, []remoteSource{peer, peer, peer})
			require.NoError(t, err)
			validate := func() error {
				return pool.withLockedState(ctx, &copies, func(view kvcache.CacheView) error {
					return pool.validateTxns(&batch, view)
				})
			}
			if tc.underpriced {
				require.ErrorIs(t, validate(), errPreparationRequired)
				require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
			}
			require.NoError(t, validate())
			require.Equal(t, txpoolcfg.UnmatchedBlobTxExt, batch.txns[0].conditionalReason)
			require.Equal(t, txpoolcfg.NotSet, batch.txns[1].conditionalReason, "the second proof should never be checked")
			require.Nil(t, next.AuthAndNonces, "the skipped input should not recover signers")
		})
	}
}

func TestReplacementFeesDecidePeerSkip(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		feeCap, blobFeeCap      uint64
		replacement, copy, next txpoolcfg.DiscardReason
	}{
		{"below remote minimum", 200_000, 200_000, txpoolcfg.UnderPriced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"insufficient blob fee bump", 500_000, 200_000, txpoolcfg.ReplaceUnderpriced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"insufficient fee cap bump", 300_000, 500_000, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"below pending blob fee", 500_000, 400_000, txpoolcfg.FeeTooLow, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"replacement accepted", 500_000, 500_000, txpoolcfg.Success, txpoolcfg.UnderPriced, txpoolcfg.UnmatchedBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			sender, other := common.Address{1}, common.Address{2}
			bad := badCopyOfPooledBlob(t, pool, sender, 11)
			pool.cfg.MinFeeCap = bad.GetFeeCap().Uint64() + 1
			pool.setBlobFee(500_000)
			replacement := makeBlobSlot(12, false)
			tx := replacement.Txn.(*types.BlobTx)
			tx.TipCap.SetUint64(200_000)
			tx.FeeCap.SetUint64(tc.feeCap)
			tx.MaxFeePerBlobGas.SetUint64(tc.blobFeeCap)
			// If preparation checks this second bad proof, its fixed rejection
			// survives the retry and we see UnmatchedBlobTxExt instead of a peer skip.
			next := makeBlobSlot(13, true)
			next.Txn.GetFeeCap().SetUint64(pool.cfg.MinFeeCap)
			next.GetBlobFeeCap().SetUint64(500_000)

			var slots TxnSlots
			slots.Append(&replacement, sender[:], false)
			slots.Append(bad, sender[:], false)
			slots.Append(&next, other[:], false)
			pool.AddRemoteTxns(ctx, slots, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
			reasons, err := pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.replacement, tc.copy, tc.next}, reasons)
		})
	}
}

func TestUnrelatedSenderPenaltyKeepsPeerSkipAfterReplacement(t *testing.T) {
	ctx := t.Context()
	pool, overLimit, _ := blobPoolWithSenderOverAccountSlots(t)
	pool.pragueTime = common.NewUint64(0)
	sender, other := common.Address{1}, common.Address{3}
	badCopy := badCopyOfPooledBlob(t, pool, sender, 11)
	replacement := makeBlobSlot(12, false)
	replacement.GetTipCap().SetUint64(300_000)
	replacement.GetFeeCap().SetUint64(500_000)
	replacement.GetBlobFeeCap().SetUint64(500_000)

	var first, second TxnSlots
	first.Append(newTestSenderTxnSlot(t, overLimit, 2), overLimit[:], false)
	first.Append(&replacement, sender[:], false)
	pool.AddRemoteTxns(ctx, first, gointerfaces.ConvertHashToH512([64]byte{1}), nil)

	// The copy qualifies on its own even after replacement. Its bad proof
	// must stop both signer recovery and further proof checks for this peer.
	setCode := remoteSetCodeTxn(t, 0, 1)
	next := makeBlobSlot(13, true)
	second.Append(badCopy, sender[:], false)
	second.Append(setCode, other[:], false)
	second.Append(&next, other[:], false)
	pool.AddRemoteTxns(ctx, second, gointerfaces.ConvertHashToH512([64]byte{2}), nil)

	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	assert.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.Spammer, txpoolcfg.Success, txpoolcfg.UnmatchedBlobTxExt,
		txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.SkippedAfterKZGFailure,
	}, reasons)
	assert.Nil(t, setCode.AuthAndNonces)
}

func TestPooledProofKeepsCompletedSidecarRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		want txpoolcfg.DiscardReason
	}{
		{"commitment mismatch", txpoolcfg.BlobHashCheckFail},
		{"second bad proof", txpoolcfg.UnmatchedBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				pool := seedBlobKZGTestPool(t, ctx)
				require.NoError(t, pool.start(ctx))
				sender, other := common.Address{1}, common.Address{2}
				bad := badCopyOfPooledBlob(t, pool, sender, 11)
				// The gas limit defers the copy's proof check until after the
				// second sidecar has already failed validation.
				pool.blockGasLimit.Store(bad.GetGas() - 1)
				next := makeBlobSlot(12, true)
				next.Txn.(*types.BlobTx).GasLimit = 100_000
				if tc.want == txpoolcfg.BlobHashCheckFail {
					next.BlobBundles[0].Commitment[0] ^= 1
				}
				var slots TxnSlots
				slots.Append(bad, sender[:], false)
				slots.Append(&next, other[:], false)
				reasons := submitRemoteBatchExpectingKicks(t, pool, slots, 1)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, tc.want}, reasons)
			})
		})
	}
}

// The copy exceeds the new block gas limit, so its proof matters only while
// the original stays pooled. The replacement raises the transfer value, so
// inserting the successor first raises the required tip from 200,000 to 400,000.
func blobReplacementBatch(t *testing.T, pool *TxPool, sender common.Address) (successor, replacement, badCopy *TxnSlot) {
	t.Helper()
	badCopy = badCopyOfPooledBlob(t, pool, sender, 11)
	pool.blockGasLimit.Store(badCopy.GetGas() - 1)
	successor = encodeRemoteTxn(t, newTestTxnSlot(1, 0, 20, 40, 100_000))
	slot := makeBlobSlot(12, false)
	tx := slot.Txn.(*types.BlobTx)
	tx.GasLimit = 100_000
	tx.GetValue().AddUint64(badCopy.Txn.GetValue(), 1)
	tx.TipCap.SetUint64(250_000)
	tx.FeeCap.SetUint64(500_000)
	tx.MaxFeePerBlobGas.SetUint64(500_000)
	return successor, &slot, badCopy
}

func TestRejectedReplacementCannotUseItsOwnPenalty(t *testing.T) {
	pool := seedBlobKZGTestPool(t, t.Context())
	require.NoError(t, pool.start(t.Context()))
	sender := common.Address{1}
	successor, replacement, badCopy := blobReplacementBatch(t, pool, sender)
	pool.cfg.AccountSlots = 1
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, successor))

	// The replacement's penalty evicts the successor. It cannot make the
	// replacement itself eligible, so the original stays pooled.
	next := makeBlobSlot(13, true)
	next.Txn.(*types.BlobTx).GasLimit = 100_000
	next.Nonce, next.Txn.(*types.BlobTx).Nonce = 1, 1
	got := submitRemoteTxns(t, pool, sender, replacement, badCopy, &next)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, got)
}

func TestSenderPenaltyCanLowerReplacementTipBeforePeerSkip(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		tip, blobFeeCap         uint64
		replacement, copy, next txpoolcfg.DiscardReason
	}{
		{"insufficient blob fee bump", 250_000, 200_000, txpoolcfg.ReplaceUnderpriced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"insufficient tip bump", 150_000, 500_000, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"sufficient tip after penalty", 250_000, 500_000, txpoolcfg.Success, txpoolcfg.GasLimitTooHigh, txpoolcfg.UnmatchedBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			sender, other := common.Address{1}, common.Address{2}
			successor, replacement, badCopy := blobReplacementBatch(t, pool, sender)
			pool.cfg.AccountSlots = 1
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success},
				submitRemoteTxns(t, pool, sender, successor))

			// Evicting the successor lowers the required tip to the base bump.
			replacement.Txn.GetTipCap().SetUint64(tc.tip)
			replacement.GetBlobFeeCap().SetUint64(tc.blobFeeCap)
			next := makeBlobSlot(13, true)
			next.Txn.(*types.BlobTx).GasLimit = 100_000
			var slots TxnSlots
			slots.Append(newTestSenderTxnSlot(t, sender, 2), sender[:], false)
			slots.Append(replacement, sender[:], false)
			slots.Append(badCopy, sender[:], false)
			slots.Append(&next, other[:], false)
			reasons, err := pool.addNewTxns(ctx, slots, nil)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, tc.replacement, tc.copy, tc.next}, reasons)
		})
	}
}

func TestPooledSidecarFailureSkipsPenaltyBeforeNextPeer(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		tip                             uint64
		replacement, copy, first, other txpoolcfg.DiscardReason
	}{
		{"tip below increased threshold", 250_000, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.Spammer},
		{"tip meets increased threshold", 400_000, txpoolcfg.Success, txpoolcfg.GasLimitTooHigh, txpoolcfg.Spammer, txpoolcfg.InsufficientFunds},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, sender, highest := blobPoolWithSenderOverAccountSlots(t)
			blobSender := common.Address{1}
			successor, replacement, badCopy := blobReplacementBatch(t, pool, blobSender)
			replacement.Txn.GetTipCap().SetUint64(tc.tip)

			var slots TxnSlots
			slots.Append(successor, blobSender[:], false)
			slots.Append(replacement, blobSender[:], false)
			slots.Append(badCopy, blobSender[:], false)
			slots.Append(newTestSenderTxnSlot(t, sender, 2), sender[:], false)
			// The slot check comes before the balance check. Once the skipped input
			// frees no slot, this unaffordable transaction must trigger its own penalty.
			unaffordable := encodeRemoteTxn(t, newTestTxnSlot(3, 0, 1, common.Ether, 100_000))
			slots.Append(unaffordable, sender[:], false)
			first := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{1})}
			other := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{2})}
			reasons, err := pool.addNewTxns(t.Context(), slots, []remoteSource{other, other, first, first, other})
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, tc.replacement, tc.copy, tc.first, tc.other}, reasons)
			require.NotContains(t, pool.byHash, string(highest.IDHash[:]))
		})
	}
}

func TestSkippedPenaltyKeepsValidatedAccountState(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.AccountSlots = 1
	blobSender, overLimit, unfunded := common.Address{1}, common.Address{2}, common.Address{5}
	chain := seedRemoteNonceChain(t, pool, overLimit, 4)
	successor, replacement, badCopy := blobReplacementBatch(t, pool, blobSender)
	later := makeBlobSlot(13, false)
	later.Txn.(*types.BlobTx).GasLimit = 100_000

	// The first penalty leaves the sender over its limit. Whether the second
	// penalty applies depends on the replacement decision at insertion.
	var slots TxnSlots
	slots.Append(newTestSenderTxnSlot(t, overLimit, 4), overLimit[:], false)
	slots.Append(successor, blobSender[:], false)
	slots.Append(replacement, blobSender[:], false)
	slots.Append(badCopy, blobSender[:], false)
	slots.Append(newTestSenderTxnSlot(t, overLimit, 5), overLimit[:], false)
	slots.Append(&later, unfunded[:], false)
	// Before Prague the SetCode rejection precedes the sender slot check.
	slots.Append(remoteSetCodeTxn(t, 6, 1), overLimit[:], false)
	peer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{1})}
	other := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{2})}
	batch, err := pool.prepareTxns(ctx, slots, []remoteSource{other, other, other, peer, peer, other, other})
	require.NoError(t, err)
	admit := func() error {
		return pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
			if err := pool.validateTxns(&batch, view); err != nil {
				return err
			}
			// The coherent cache can publish a new balance into the open view.
			// The blob failed validation, so its proof has not been checked.
			require.Equal(t, txpoolcfg.InsufficientFunds, batch.txns[5].reason)
			pool._stateCache.OnNewBlock(newBlockChangeForAccounts(common.Hash{1}, 0, unfunded))
			_, err := pool.addTxns(view, &batch, false)
			return err
		})
	}
	require.ErrorIs(t, admit(), errPreparationRequired)
	require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
	require.NoError(t, admit())
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.Spammer, txpoolcfg.Success, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt,
		txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.InsufficientFunds, txpoolcfg.TypeNotActivated,
	}, batch.reasons())
	require.Equal(t, 2, pool.all.count(chain[0].SenderID))
	require.NotContains(t, pool.byHash, string(later.IDHash[:]))
}

func TestSkippedPenaltyKeepsOtherPeersAdmissionResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		pool, overLimit, highest := blobPoolWithSenderOverAccountSlots(t)
		blobSender, atLimit := common.Address{1}, common.Address{3}
		ordinary := func(nonce uint64) *TxnSlot {
			return encodeRemoteTxn(t, newTestTxnSlot(nonce, 0, 2, 4, 100_000))
		}
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, atLimit, ordinary(0)))

		firstPeer := gointerfaces.ConvertHashToH512([64]byte{1})
		sentry := sentryproto.NewMockSentryClient(gomock.NewController(t))
		sentry.EXPECT().PenalizePeer(gomock.Any(), &sentryproto.PenalizePeerRequest{
			PeerId: firstPeer, Penalty: sentryproto.PenaltyKind_Kick,
		}).Return(&emptypb.Empty{}, nil)

		// Only insertion can tell whether the replacement removes the original.
		// Until then the copy's bad proof can still cancel the planned penalty.
		successor, replacement, badCopy := blobReplacementBatch(t, pool, blobSender)
		var first, second, third TxnSlots
		first.Append(successor, blobSender[:], false)
		first.Append(replacement, blobSender[:], false)
		first.Append(badCopy, blobSender[:], false)
		first.Append(newTestSenderTxnSlot(t, overLimit, 2), overLimit[:], false)
		pool.AddRemoteTxns(ctx, first, firstPeer, sentry)

		laterBlob := makeBlobSlot(13, true)
		laterBlob.Txn.(*types.BlobTx).GasLimit = 100_000
		laterBlob.Nonce, laterBlob.Txn.(*types.BlobTx).Nonce = 3, 3
		second.Append(&laterBlob, overLimit[:], false)
		// The blob relies on the first peer's planned eviction. If that eviction
		// is canceled, the blob fails the slot check and its bad proof must
		// not cause the pool to skip this peer's next transaction.
		second.Append(ordinary(1), atLimit[:], false)
		pool.AddRemoteTxns(ctx, second, gointerfaces.ConvertHashToH512([64]byte{2}), sentry)

		// Both transactions from atLimit must see its slot count from before the batch.
		third.Append(ordinary(2), atLimit[:], false)
		pool.AddRemoteTxns(ctx, third, gointerfaces.ConvertHashToH512([64]byte{3}), sentry)

		reasons, err := pool.processRemoteBatch(ctx)
		require.NoError(t, err)
		assert.Equal(t, []txpoolcfg.DiscardReason{
			txpoolcfg.Success, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure,
			txpoolcfg.Spammer, txpoolcfg.Success, txpoolcfg.Success,
		}, reasons)
		_, retained := pool.byHash[string(highest.IDHash[:])]
		assert.False(t, retained, "the second peer's input charges the sender penalty")
		assert.Equal(t, 3, pool.all.count(pool.senders.senderIDs[atLimit]), "the sender at the limit keeps both inputs")
		synctest.Wait()
	})
}

func TestSkippedConditionalPreparationKeepsBlobSlotRejection(t *testing.T) {
	ctx := t.Context()
	pool, overLimit, highest := blobPoolWithSenderOverAccountSlots(t)
	atBlobLimit, firstSender := common.Address{1}, common.Address{3}
	successor, replacement, badCopy := blobReplacementBatch(t, pool, atBlobLimit)
	pool.cfg.BlobSlots = uint64(len(badCopy.GetBlobHashes()))

	peerA := gointerfaces.ConvertHashToH512([64]byte{1})
	peerB := gointerfaces.ConvertHashToH512([64]byte{2})
	var first, middle, last TxnSlots
	bad := makeBlobSlot(10, true)
	bad.Txn.(*types.BlobTx).GasLimit = 100_000
	first.Append(&bad, firstSender[:], false)
	pool.AddRemoteTxns(ctx, first, peerA, nil)

	// Only insertion can decide whether the copy's bad proof cancels
	// the sender penalty planned for peer B's next transaction.
	middle.Append(successor, atBlobLimit[:], false)
	middle.Append(replacement, atBlobLimit[:], false)
	middle.Append(badCopy, atBlobLimit[:], false)
	middle.Append(newTestSenderTxnSlot(t, overLimit, 2), overLimit[:], false)
	pool.AddRemoteTxns(ctx, middle, peerB, nil)

	// The pending penalty schedules extra preparation for the last blob.
	// Peer A has already failed a proof, so that work must stay skipped.
	later := makeBlobSlot(14, false)
	later.Txn.(*types.BlobTx).GasLimit = 100_000
	later.Nonce, later.Txn.(*types.BlobTx).Nonce = 1, 1
	last.Append(&later, atBlobLimit[:], false)
	pool.AddRemoteTxns(ctx, last, peerA, nil)

	onAdmissionView(pool, func() {
		pool._chainDB = &failSecondTemporalReadDB{
			TemporalRoDB: pool._chainDB,
			err:          errors.New("repeated preparation after a peer skip"),
		}
	})
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.Success, txpoolcfg.NotReplaced, txpoolcfg.UnmatchedBlobTxExt,
		txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.BlobSlotsOverflow,
	}, reasons)
	require.Contains(t, pool.byHash, string(highest.IDHash[:]))
	require.Empty(t, pool.unprocessedRemoteTxns.Txns)
}

func TestBlobProofAfterDefiniteEvictionSkipsSignerRecovery(t *testing.T) {
	ctx := t.Context()
	pool, sender, _ := blobPoolWithSenderOverAccountSlots(t)
	pool.pragueTime, pool.osakaTime = common.NewUint64(0), common.NewUint64(0)
	setCode := remoteSetCodeTxn(t, 0, 1)
	blob := makeBlobSlot(12, false)
	blob.Nonce, blob.Txn.(*types.BlobTx).Nonce = 2, 2
	blob.Txn.(*types.BlobTx).GasLimit = setCode.GetGas()
	raiseGasLimitAtAdmission(pool, setCode.GetGas())

	// No earlier proof can cancel the first input's penalty, so the blob
	// can rely on the slot it will free. Its legacy proof fails under Osaka
	// and should stop signer recovery for the same peer.
	other := common.Address{3}
	var slots TxnSlots
	slots.Append(newTestSenderTxnSlot(t, sender, 3), sender[:], false)
	slots.Append(&blob, sender[:], false)
	slots.Append(setCode, other[:], false)
	pool.AddRemoteTxns(ctx, slots, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons)
	require.Nil(t, setCode.AuthAndNonces, "the skipped SetCode input must not run signer recovery")
}

func TestPooledProofUsesMembershipAtAdmission(t *testing.T) {
	for _, tc := range []struct {
		name               string
		lowerGasLimit      bool
		wantCopy, wantNext txpoolcfg.DiscardReason
	}{
		{"copy exceeds gas limit", true, txpoolcfg.GasLimitTooHigh, txpoolcfg.Success},
		{"copy still qualifies", false, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			sender, other := common.Address{1}, common.Address{2}
			bad := badCopyOfPooledBlob(t, pool, sender, 11)

			onAdmissionView(pool, func() {
				pool.lock.Lock()
				defer pool.lock.Unlock()
				pool.discardLocked(pool.pending.PopWorst(), txpoolcfg.PendingPoolOverflow)
				if tc.lowerGasLimit {
					pool.blockGasLimit.Store(bad.GetGas() - 1)
				}
			})
			// A second bad proof would be visible if preparation continued
			// after a failure that still counts.
			next := makeBlobSlot(12, !tc.lowerGasLimit)
			next.Txn.(*types.BlobTx).GasLimit = 100_000
			var slots TxnSlots
			slots.Append(bad, sender[:], false)
			slots.Append(&next, other[:], false)
			reasons, err := pool.addNewTxns(ctx, slots, nil)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.wantCopy, tc.wantNext}, reasons)
			require.NotContains(t, pool.byHash, string(bad.IDHash[:]))
		})
	}
}

func TestPooledProofDoesNotSkipPeerAfterNonceGapOpens(t *testing.T) {
	ctx := t.Context()
	pool, overLimit, _ := blobPoolWithSenderOverAccountSlots(t)
	pool.cfg.MaxNonceGap = 1
	sender, other := common.Address{1}, common.Address{3}
	nonceRetrySender(t, pool, 8)
	original := makeBlobSlot(11, false)
	original.Nonce, original.Txn.(*types.BlobTx).Nonce = 8, 8
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, &original))

	// The original leaves the pool after preparation. A later sender penalty
	// triggers the final nonce-gap check, which rejects the copy before its
	// bad proof can affect the peer's next transaction.
	onAdmissionView(pool, func() { nonceRetrySender(t, pool, 0) })
	bad := makeBlobSlot(11, true)
	bad.Nonce, bad.Txn = original.Nonce, original.Txn
	next := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 300_000, 300_000, 100_000))
	var slots TxnSlots
	slots.Append(&bad, sender[:], false)
	slots.Append(newTestSenderTxnSlot(t, overLimit, 2), overLimit[:], false)
	slots.Append(next, other[:], false)
	peer := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{1})}
	another := remoteSource{peerID: gointerfaces.ConvertHashToH512([64]byte{2})}
	reasons, err := pool.addNewTxns(ctx, slots, []remoteSource{peer, another, peer})
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant, txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
}

func TestPooledProofStaysConditionalAcrossPreparationRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		pool := seedBlobKZGTestPool(t, ctx)
		require.NoError(t, pool.start(ctx))
		sender, other := common.Address{1}, common.Address{2}
		blob := makeBlobSlot(11, false)
		blob.Txn.(*types.BlobTx).GasLimit = 200_000
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, &blob))

		// Osaka requires cell proofs. The matching hash is the only reason to
		// check the legacy sidecar while the copy exceeds the block gas limit.
		pool.osakaTime = common.NewUint64(0)
		gas := blob.GetGas()
		pool.blockGasLimit.Store(gas - 1)
		cache := &stateViewProbe{Cache: pool._stateCache}
		pool._stateCache = cache
		var beforeView func()
		beforeView = func() {
			if cache.views <= 2 {
				// Keep the original pooled through the precheck and the first admission pass.
				cache.onView = beforeView
				return
			}
			// After the proof check, evict the original and let the copy fit
			// for one retry. It exceeds the limit again at insertion.
			pool.lock.Lock()
			defer pool.lock.Unlock()
			require.Equal(t, 1, pool.pending.Len())
			pool.discardLocked(pool.pending.PopWorst(), txpoolcfg.PendingPoolOverflow)
			pool.blockGasLimit.Store(gas)
			cache.onView = func() { pool.blockGasLimit.Store(gas - 1) }
		}
		cache.onView = beforeView

		copy := blob
		var batch TxnSlots
		batch.Append(&copy, sender[:], false)
		batch.Append(newTestSenderTxnSlot(t, other, 0), other[:], false)
		reasons := submitRemoteBatchExpectingKicks(t, pool, batch, 0)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.GasLimitTooHigh, txpoolcfg.Success}, reasons)
	})
}

func TestBlobKZGVerifiedOutsidePoolLock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	a0 := [20]byte{1}

	t.Run("locked validation does not verify proofs", func(t *testing.T) {
		bad := makeBlobSlot(0x90, true)
		var slots TxnSlots
		slots.Append(&bad, a0[:], false)
		batch := newAdmissionBatch(slots, nil)
		err := pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
			require.ErrorIs(t, pool.validateTxns(&batch, view), errPreparationRequired)
			// Bypass preparation with a bad proof. If the locked pass verifies this
			// type-3 sidecar, it will record UnmatchedBlobTxExt for this input.
			batch.txns[0].needsPreparation = false
			return pool.validateTxns(&batch, view)
		})
		require.NoError(t, err)
		assert.Equal(t, txpoolcfg.NotSet, batch.txns[0].reason)
	})

	t.Run("bad proof is still rejected", func(t *testing.T) {
		bad := makeBlobSlot(0x91, true)
		var slots TxnSlots
		slots.Append(&bad, a0[:], true)
		reasons, err := pool.AddLocalTxns(ctx, slots)
		require.NoError(t, err)
		assert.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)
	})
}

func TestRemoteBlobReadmissionAfterSenderPenalty(t *testing.T) {
	_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, testforks.Forks["Cancun"])
	pool.cfg.AccountSlots = 1
	blob := makeBlobSlot(3, false)
	blob.Nonce = 1
	blobTx := blob.Txn.(*types.BlobTx)
	blobTx.Nonce, blobTx.GasLimit = blob.Nonce, 100_000
	pool.cfg.BlobSlots = uint64(len(blob.GetBlobHashes()))
	pool.cfg.TotalBlobPoolLimit = pool.cfg.BlobSlots
	resubmitted := blob
	reasons := submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), &blob)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	reasons = submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 2), &resubmitted)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
	require.Contains(t, pool.byHash, string(blob.IDHash[:]))
}

func submitRemoteBatchExpectingKicks(t *testing.T, pool *TxPool, batch TxnSlots, kicks int) []txpoolcfg.DiscardReason {
	t.Helper()
	peer := gointerfaces.ConvertHashToH512([64]byte{1})
	sentry := sentryproto.NewMockSentryClient(gomock.NewController(t))
	sentry.EXPECT().PenalizePeer(gomock.Any(), &sentryproto.PenalizePeerRequest{
		PeerId: peer, Penalty: sentryproto.PenaltyKind_Kick,
	}).Return(&emptypb.Empty{}, nil).Times(kicks)
	pool.AddRemoteTxns(t.Context(), batch, peer, sentry)
	reasons, err := pool.processRemoteBatch(t.Context())
	require.NoError(t, err)
	synctest.Wait() // The pool sends peer penalties asynchronously.
	return reasons
}

func TestRemoteBlobProofAfterSenderPenalty(t *testing.T) {
	for _, tc := range []struct {
		name               string
		highestLocal       bool
		wantBlob, wantNext txpoolcfg.DiscardReason
		wantKicks          int
	}{
		{"remote entry can be evicted", false, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, 1},
		{"local entry blocks eviction", true, txpoolcfg.Spammer, txpoolcfg.Success, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				pool := seedBlobKZGTestPool(t, ctx)
				require.NoError(t, pool.start(ctx))
				pool.cfg.AccountSlots = 1
				sender := common.Address{2}
				highest := newTestSenderTxnSlot(t, sender, 1)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success},
					submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0)))
				if tc.highestLocal {
					var local TxnSlots
					local.Append(highest, sender[:], true)
					reasons, err := pool.AddLocalTxns(ctx, local)
					require.NoError(t, err)
					require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				} else {
					require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, highest))
				}

				blob := makeBlobSlot(3, true)
				blob.Nonce = highest.Nonce
				blob.Txn.(*types.BlobTx).Nonce = blob.Nonce
				require.NotContains(t, pool.byHash, string(blob.IDHash[:]))
				// The next input shares the peer but has its own sender with a free slot.
				nextSender := common.Address{3}
				next := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 300_000, 300_000, 100_000))
				var batch TxnSlots
				batch.Append(newTestSenderTxnSlot(t, sender, 2), sender[:], false)
				batch.Append(&blob, sender[:], false)
				batch.Append(next, nextSender[:], false)
				reasons := submitRemoteBatchExpectingKicks(t, pool, batch, tc.wantKicks)

				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, tc.wantBlob, tc.wantNext}, reasons)
				_, keptHighest := pool.byHash[string(highest.IDHash[:])]
				require.Equal(t, tc.highestLocal, keptHighest, "only the local entry should survive the sender penalty")
				_, admittedNext := pool.byHash[string(next.IDHash[:])]
				require.Equal(t, tc.wantNext == txpoolcfg.Success, admittedNext, "next input from the same peer")
			})
		})
	}
}

func TestPooledBlobProofAfterSenderPenalty(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		blobNonce              uint64
		badNextProof           bool
		wantBlob, wantNext     txpoolcfg.DiscardReason
		wantEntries, wantKicks int
	}{
		{"original evicted", 3, false, txpoolcfg.Spammer, txpoolcfg.Success, 1, 0},
		{"original retained", 0, true, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				pool := seedBlobKZGTestPool(t, ctx)
				require.NoError(t, pool.start(ctx))
				sender, other := common.Address{1}, common.Address{2}
				pooled := makeBlobSlot(1, false)
				pooled.Nonce, pooled.Txn.(*types.BlobTx).Nonce = tc.blobNonce, tc.blobNonce
				var seed [4]*TxnSlot
				for i := range seed {
					seed[i] = newTestSenderTxnSlot(t, sender, uint64(i))
				}
				seed[tc.blobNonce] = &pooled
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success},
					submitRemoteTxns(t, pool, sender, seed[:]...))
				pool.cfg.AccountSlots = 1

				// The first penalty evicts nonces 2 and 3, leaving the sender over
				// its limit. Only a copy that is still pooled qualifies for a proof check.
				replay := makeBlobSlot(1, true)
				replay.Txn, replay.Nonce = pooled.Txn, pooled.Nonce
				next := makeBlobSlot(2, tc.badNextProof)
				var batch TxnSlots
				batch.Append(newTestSenderTxnSlot(t, sender, 4), sender[:], false)
				batch.Append(&replay, sender[:], false)
				batch.Append(&next, other[:], false)
				reasons := submitRemoteBatchExpectingKicks(t, pool, batch, tc.wantKicks)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, tc.wantBlob, tc.wantNext}, reasons)
				require.Equal(t, tc.wantEntries, pool.all.count(pooled.SenderID))
				require.Contains(t, pool.byHash, string(seed[0].IDHash[:]))
			})
		})
	}
}

func TestBlobSlotsOverflowDoesNotPunishSender(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	sender := common.Address{1}
	var local TxnSlots
	for nonce := range uint64(2) {
		slot := makeBlobSlot(byte(nonce+1), false)
		slot.Nonce = nonce
		slot.Txn.(*types.BlobTx).Nonce = nonce
		slot.Txn.(*types.BlobTx).GasLimit = 100_000
		local.Append(&slot, sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, local)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	pool.cfg.BlobSlots = pool.totalBlobsInPool.Load()
	overflow := makeBlobSlot(3, false)
	overflow.Nonce = 2
	overflow.Txn.(*types.BlobTx).Nonce = 2
	overflow.Txn.(*types.BlobTx).GasLimit = 100_000
	reasons = submitRemoteTxns(t, pool, sender, &overflow)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.BlobSlotsOverflow}, reasons)
	require.Len(t, pool.byHash, 2)
	for _, slot := range local.Txns {
		require.Contains(t, pool.byHash, string(slot.IDHash[:]))
	}

	// A copy of a local blob uses no new slots, even when its sender is over
	// the remote limit and the pool is full.
	pool.cfg.BlobSlots = 0
	pool.cfg.TotalBlobPoolLimit = pool.totalBlobsInPool.Load()
	resubmitted := *local.Txns[0]
	reasons = submitRemoteTxns(t, pool, sender, &resubmitted)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, reasons)
}
