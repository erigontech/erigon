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
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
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

		reasons, err := prepareTxnReasons(ctx, pool, slots, []remoteSource{peer, peer})
		require.NoError(t, err)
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

		reasons, err := prepareTxnReasons(ctx, pool, slots, nil)
		require.NoError(t, err)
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

		reasons, err := prepareTxnReasons(ctx, pool, slots, nil)
		require.NoError(t, err)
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

func TestDeferredBlobProofFailureSkipsSenderPenalty(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	require.NoError(t, pool.start(ctx))
	pool.cfg.AccountSlots = 1
	sender := common.Address{2}
	highest := newTestSenderTxnSlot(t, sender, 1)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success},
		submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), highest))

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

func TestBlobPoolLimitsApplyToNewHashesBeforeKZG(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limit  func(cfg *txpoolcfg.Config, blobs uint64)
		reason txpoolcfg.DiscardReason
	}{
		{"total", func(cfg *txpoolcfg.Config, blobs uint64) { cfg.TotalBlobPoolLimit = blobs }, txpoolcfg.BlobPoolOverflow},
		{"per-sender", func(cfg *txpoolcfg.Config, blobs uint64) { cfg.BlobSlots = blobs }, txpoolcfg.BlobSlotsOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			sender := common.Address{1}
			blob := makeBlobSlot(0x7f, false)
			tc.limit(&pool.cfg, uint64(len(blob.GetBlobHashes())))
			reasons := submitRemoteTxns(t, pool, sender, &blob)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			resubmitted := blob
			reasons = submitRemoteTxns(t, pool, sender, &resubmitted)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, reasons)

			bad := makeBlobSlot(0x80, true)
			second := makeBlobSlot(0x81, true)
			var slots TxnSlots
			slots.Append(&bad, sender[:], false)
			slots.Append(&second, sender[:], false)
			batch, err := pool.prepareTxns(ctx, slots, nil)
			require.NoError(t, err)
			require.NoError(t, pool.withLockedState(ctx, &slots, func(_ kv.TemporalTx, view kvcache.CacheView) error {
				return pool.planPreparation(&batch, view)
			}), "both inputs can be rejected before proof verification")
			pool.AddRemoteTxns(ctx, slots, nil, nil)

			reasons, err = pool.processRemoteBatch(ctx)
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

	pool.osakaTime = common.NewUint64(0)
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)

	// A higher price floor rejects the inner transaction, but the two remote
	// copies still need a result for the proof format supplied by their peer.
	pool.cfg.MinFeeCap = blob.GetFeeCap().Uint64() + 1
	txns.Append(&blob, sender[:], false)
	want := []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}
	reasons, err = prepareTxnReasons(ctx, pool, txns, nil)
	require.NoError(t, err)
	require.Equal(t, want, reasons)
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, want, reasons)
}

func TestRemoteBlobSidecarBeforeAndAfterLocalAdmission(t *testing.T) {
	ctx := t.Context()
	pool := seedBlobKZGTestPool(t, ctx)
	sender := common.Address{1}
	blob := makeBlobSlot(0x52, false)
	pool.cfg.MinFeeCap = blob.GetFeeCap().Uint64() + 1
	withoutSidecar := blob
	withoutSidecar.BlobBundles = nil

	// A possible duplicate still gets the price rejection if the earlier copy
	// fails insertion. Its sidecar must not cause later inputs to be skipped.
	pool.pendingBlobFee.Store(blob.GetBlobFeeCap().Uint64() + 1)
	badCopy := makeBlobSlot(0x52, true)
	other := common.Address{2}
	var rejected TxnSlots
	rejected.Append(&blob, sender[:], true)
	rejected.Append(&badCopy, sender[:], false)
	rejected.Append(newTestTxnSlot(0, 0, 300_000, 300_000, 100_000), other[:], false)
	reasons, err := pool.addNewTxns(ctx, rejected, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.FeeTooLow, txpoolcfg.UnderPriced, txpoolcfg.Success}, reasons)

	// The same remote input is underpriced on both sides of the local input.
	// Only the later copy can be a duplicate and needs its sidecar checked.
	pool.pendingBlobFee.Store(blob.GetBlobFeeCap().Uint64())
	var txns TxnSlots
	txns.Append(&withoutSidecar, sender[:], false)
	txns.Append(&blob, sender[:], true)
	txns.Append(&withoutSidecar, sender[:], false)
	txns.Append(&blob, sender[:], false)
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.UnderPriced, txpoolcfg.Success, txpoolcfg.UnequalBlobTxExt, txpoolcfg.DuplicateHash,
	}, reasons)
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
		coreDb, cache := pool.chainDB()
		coreTx, err := coreDb.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer coreTx.Rollback()
		cacheView, err := cache.View(ctx, coreTx)
		require.NoError(t, err)

		pool.lock.Lock()
		defer pool.lock.Unlock()
		require.NoError(t, pool.senders.registerNewSenders(&slots, pool.logger))
		batch := newAdmissionBatch(slots, nil)
		require.ErrorIs(t, pool.planPreparation(&batch, cacheView), errPreparationRequired)
		// The invalid proof makes a second verification in the locked pass observable.
		batch.txns[0].needsPreparation = false
		require.NoError(t, pool.validateAdmissionPolicy(&batch.txns[0], cacheView))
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
	var remote TxnSlots
	remote.Append(&overflow, sender[:], false)
	pool.AddRemoteTxns(ctx, remote, nil, nil)
	reasons, err = pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Len(t, pool.byHash, 2)
	require.Equal(t, txpoolcfg.BlobSlotsOverflow, reasons[0])
	for _, slot := range local.Txns {
		require.Contains(t, pool.byHash, string(slot.IDHash[:]))
	}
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
