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

	bad := makeBlobSlot(0x65, true)
	bad.Txn = blob.Txn
	onAdmissionView(pool, func() {
		pool.lock.Lock()
		defer pool.lock.Unlock()
		pool.discardLocked(pool.pending.PopWorst(), txpoolcfg.PendingPoolOverflow)
	})
	reasons = submitRemoteTxns(t, pool, sender, &bad)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)
	require.NotContains(t, pool.byHash, string(blob.IDHash[:]))
}

func TestRemoteKZGSkipPreservesAdmissionReasons(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	pool := seedBlobKZGTestPool(t, ctx)
	pool.cfg.AccountSlots = 1
	require.NoError(t, pool.start(ctx))
	a0, a1, a2 := [20]byte{1}, [20]byte{2}, [20]byte{3}

	goodBlob := makeBlobSlot(0x61, false)
	pool.cfg.MinFeeCap = goodBlob.GetFeeCap().Uint64() + 1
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
	bad.Txn = goodBlob.Txn
	skippedCopy := *skipped
	var fromAttacker TxnSlots
	fromAttacker.Append(&bad, a0[:], false)
	fromAttacker.Append(&skippedCopy, a1[:], false)
	overLimit := makeBlobSlot(0x65, false)
	overLimit.GetFeeCap().SetUint64(pool.cfg.MinFeeCap)
	fromAttacker.Append(&overLimit, a1[:], false)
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
			pool.AddRemoteTxns(ctx, slots, nil, nil)

			reasons, err := pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.reason, tc.reason}, reasons)
		})
	}
}

func TestQueuedBlobProofAfterLocalAdmission(t *testing.T) {
	for _, tc := range []struct {
		name               string
		replace, bad       bool
		wantCopy, wantNext txpoolcfg.DiscardReason
	}{
		{"valid copy", false, false, txpoolcfg.DuplicateHash, txpoolcfg.Success},
		{"bad proof", false, true, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
		{"valid copy after replacement", true, false, txpoolcfg.UnderPriced, txpoolcfg.Success},
		{"bad proof after replacement", true, true, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := seedBlobKZGTestPool(t, ctx)
			require.NoError(t, pool.start(ctx))
			sender, other := common.Address{1}, common.Address{2}
			original := makeBlobSlot(11, false)
			pool.cfg.MinFeeCap = original.GetFeeCap().Uint64() + 1
			var remote, local TxnSlots
			if tc.replace {
				replacement := makeBlobSlot(12, false)
				replacement.GetTipCap().SetUint64(300_000)
				replacement.GetFeeCap().SetUint64(500_000)
				replacement.GetBlobFeeCap().SetUint64(500_000)
				remote.Append(&replacement, sender[:], false)
			}
			replay := makeBlobSlot(11, tc.bad)
			replay.Txn = original.Txn
			remote.Append(&replay, sender[:], false)
			next := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 300_000, 300_000, 100_000))
			remote.Append(next, other[:], false)
			pool.AddRemoteTxns(ctx, remote, gointerfaces.ConvertHashToH512([64]byte{1}), nil)

			local.Append(&original, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, local)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			reasons, err = pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			if tc.replace {
				require.NotContains(t, pool.byHash, string(original.IDHash[:]))
				require.Equal(t, txpoolcfg.Success, reasons[0])
				reasons = reasons[1:]
			} else {
				require.Same(t, &original, pool.byHash[string(original.IDHash[:])].TxnSlot)
			}
			require.Equal(t, []txpoolcfg.DiscardReason{tc.wantCopy, tc.wantNext}, reasons)
		})
	}
}

func TestPooledProofStopsPreparationForItsPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		pool := seedBlobKZGTestPool(t, ctx)
		require.NoError(t, pool.start(ctx))
		pool.pragueTime = common.NewUint64(0)

		var batch TxnSlots
		other := common.Address{4}
		first := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 300_000, 300_000, 100_000))
		batch.Append(first, other[:], false)
		for i := byte(1); i <= 3; i++ {
			sender := common.Address{i}
			original := makeBlobSlot(i, false)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, &original))
			bad := makeBlobSlot(i, true)
			bad.Txn = original.Txn
			batch.Append(&bad, sender[:], false)
		}
		pool.cfg.MinFeeCap = batch.Txns[1].GetFeeCap().Uint64() + 1
		next := newTestSetCodeTxnSlot(1, 0, 1, pool.cfg.MinFeeCap+1, 100_000)
		batch.Append(next, other[:], false)

		cache := &stateViewProbe{Cache: pool._stateCache}
		pool._stateCache = cache
		reasons := submitRemoteBatchExpectingKicks(t, pool, batch, 1)
		require.Equal(t, []txpoolcfg.DiscardReason{
			txpoolcfg.Success, txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure,
			txpoolcfg.SkippedAfterKZGFailure, txpoolcfg.SkippedAfterKZGFailure,
		}, reasons)
		require.Nil(t, next.AuthAndNonces, "the skipped input should not recover signers")
		require.LessOrEqual(t, cache.views, 3, "the peer's remaining copies must not each trigger a retry")
	})
}

func TestDeferredProofKeepsCompletedSidecarRejection(t *testing.T) {
	for _, tc := range []struct {
		name          string
		anotherSentry bool
		want          txpoolcfg.DiscardReason
	}{
		{"commitment mismatch", false, txpoolcfg.BlobHashCheckFail},
		{"second bad proof", false, txpoolcfg.UnmatchedBlobTxExt},
		{"second bad proof through another sentry", true, txpoolcfg.UnmatchedBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				pool := seedBlobKZGTestPool(t, ctx)
				require.NoError(t, pool.start(ctx))
				sender, other := common.Address{1}, common.Address{2}
				bad := makeBlobSlot(11, true)
				bad.Txn.(*types.BlobTx).GasLimit = 200_000
				raiseGasLimitAtAdmission(pool, bad.GetGas())
				next := makeBlobSlot(12, true)
				next.Txn.(*types.BlobTx).GasLimit = 100_000
				if tc.want == txpoolcfg.BlobHashCheckFail {
					next.BlobBundles[0].Commitment[0] ^= 1
				}
				var slots TxnSlots
				slots.Append(&bad, sender[:], false)
				if tc.anotherSentry {
					queueFromNewSentry(t, pool, slots, 1)
					slots = TxnSlots{}
				}
				slots.Append(&next, other[:], false)
				reasons := submitRemoteBatchExpectingKicks(t, pool, slots, 1)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, tc.want}, reasons)
			})
		})
	}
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
		err := pool.withLockedState(ctx, &slots, func(_ kv.TemporalTx, view kvcache.CacheView) error {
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

func queueFromNewSentry(t *testing.T, pool *TxPool, batch TxnSlots, kicks int) {
	t.Helper()
	peer := gointerfaces.ConvertHashToH512([64]byte{1})
	sentry := sentryproto.NewMockSentryClient(gomock.NewController(t))
	sentry.EXPECT().PenalizePeer(gomock.Any(), &sentryproto.PenalizePeerRequest{
		PeerId: peer, Penalty: sentryproto.PenaltyKind_Kick,
	}).Return(&emptypb.Empty{}, nil).Times(kicks)
	pool.AddRemoteTxns(t.Context(), batch, peer, sentry)
}

func submitRemoteBatchExpectingKicks(t *testing.T, pool *TxPool, batch TxnSlots, kicks int) []txpoolcfg.DiscardReason {
	t.Helper()
	queueFromNewSentry(t, pool, batch, kicks)
	reasons, err := pool.processRemoteBatch(t.Context())
	require.NoError(t, err)
	synctest.Wait()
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

func onAdmissionView(pool *TxPool, f func()) {
	cache := &stateViewProbe{Cache: pool._stateCache}
	cache.onView = func() { cache.onView = f }
	pool._stateCache = cache
}

func raiseGasLimitAtAdmission(pool *TxPool, gas uint64) {
	pool.blockGasLimit.Store(gas - 1)
	onAdmissionView(pool, func() { pool.blockGasLimit.Store(gas) })
}
