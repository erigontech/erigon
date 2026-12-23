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
	"errors"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const announcementTestBaseFee = 200_000

func newAnnouncementTestPool(t *testing.T, cfg txpoolcfg.Config) (context.Context, *TxPool, [20]byte) {
	ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, 1)
	return ctx, pool, senders[0]
}

// newAnnouncementTestPoolWithSenders funds senderCount senders.
func newAnnouncementTestPoolWithSenders(t *testing.T, cfg txpoolcfg.Config, senderCount int) (context.Context, *TxPool, [][20]byte) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pool, err := New(ctx, make(chan Announcements, 100), mdbxtest.NewTestPoolDB(t), coreDB, cfg,
		kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)
	pool.started.Store(true)

	senders := make([][20]byte, senderCount)
	changes := make([]*remoteproto.AccountChange, senderCount)
	for i := range senders {
		senders[i][0] = 0x42
		senders[i][1] = byte(i)
		changes[i] = fundedAccountChange(senders[i])
	}
	require.NoError(t, pool.OnNewBlock(ctx, announcementTestBlock(0, 1_000_000, changes...), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	return ctx, pool, senders
}

// fundedAccountChange funds sender at nonce 5.
func fundedAccountChange(sender [20]byte) *remoteproto.AccountChange {
	acc := accounts.Account{Nonce: 5, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	return &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(sender),
		Data:    accounts.SerialiseV3(&acc),
	}
}

func announcementTestBlock(height, gasLimit uint64, changes ...*remoteproto.AccountChange) *remoteproto.StateChangeBatch {
	return &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: announcementTestBaseFee,
		BlockGasLimit:       gasLimit,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: height,
			BlockHash:   gointerfaces.ConvertHashToH256([32]byte{byte(height)}),
			Changes:     changes,
		}},
	}
}

func announcedHashes(t *testing.T, pool *TxPool) [][32]byte {
	_, _, hashes, ok := pool.announcementsForNewPeers()
	require.True(t, ok)
	announced := make([][32]byte, 0, len(hashes)/32)
	for i := 0; i < len(hashes); i += 32 {
		announced = append(announced, [32]byte(hashes[i:i+32]))
	}
	return announced
}

func TestNewPeerAnnouncementsSkipQueuedTxns(t *testing.T) {
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)

	executable := newTestTxnSlot(5, 0, 300_000, 300_000, 100_000)
	executable.IDHash[0] = 0x01
	underpriced := newTestTxnSlot(6, 0, 1, announcementTestBaseFee-1, 100_000)
	underpriced.IDHash[0] = 0x02
	gapped := newTestTxnSlot(9, 0, 300_000, 300_000, 100_000)
	gapped.IDHash[0] = 0x03
	var txns TxnSlots
	for _, slot := range []*TxnSlot{executable, underpriced, gapped} {
		txns.Append(slot, sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, PendingSubPool, pool.byHash[string(executable.IDHash[:])].currentSubPool)
	require.Equal(t, BaseFeeSubPool, pool.byHash[string(underpriced.IDHash[:])].currentSubPool)
	require.Equal(t, QueuedSubPool, pool.byHash[string(gapped.IDHash[:])].currentSubPool)

	require.ElementsMatch(t, [][32]byte{executable.IDHash, underpriced.IDHash}, announcedHashes(t, pool))
}

// addAnnouncementTestTxns adds pendingCount executable txns, then baseFeeCount underpriced ones, and returns
// the pending hashes.
func addAnnouncementTestTxns(t *testing.T, ctx context.Context, pool *TxPool, sender [20]byte, pendingCount, baseFeeCount int) [][32]byte {
	var txns TxnSlots
	var pending [][32]byte
	for i := range pendingCount + baseFeeCount {
		nonce := uint64(5 + i)
		feeCap := uint64(300_000)
		if i >= pendingCount {
			feeCap = announcementTestBaseFee - 1
		}
		slot := newTestTxnSlot(nonce, 0, feeCap, feeCap, 100_000)
		binary.BigEndian.PutUint64(slot.IDHash[:8], nonce)
		if i < pendingCount {
			pending = append(pending, slot.IDHash)
		}
		txns.Append(slot, sender[:], true)
	}
	_, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, pendingCount, pool.pending.Len())
	require.Equal(t, baseFeeCount, pool.baseFee.Len())
	return pending
}

func TestNewPeerAnnouncementsLimitPrefersPending(t *testing.T) {
	limit := int(txpoolcfg.DefaultConfig.NewPeerAnnouncementsLimit)
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	pending := addAnnouncementTestTxns(t, ctx, pool, sender, limit-4, 8)

	announced := announcedHashes(t, pool)
	require.Len(t, announced, limit)
	require.ElementsMatch(t, pending, announced[:len(pending)])
}

func TestNewPeerAnnouncementsConfiguredLimit(t *testing.T) {
	for _, tc := range []struct {
		limit uint64
		want  int
	}{
		{limit: 2, want: 2},
		{limit: 0, want: 6}, // zero disables the limit
	} {
		cfg := txpoolcfg.DefaultConfig
		cfg.NewPeerAnnouncementsLimit = tc.limit
		ctx, pool, sender := newAnnouncementTestPool(t, cfg)
		pending := addAnnouncementTestTxns(t, ctx, pool, sender, 3, 3)

		announced := announcedHashes(t, pool)
		require.Len(t, announced, tc.want, "limit %d", tc.limit)
		if tc.want <= len(pending) {
			require.Subset(t, pending, announced)
		}
	}
}

// addBaseFeeTxnsInHeapOrder adds one base-fee txn per sender, fee caps 190k, 170k, 180k and 1k, which the
// base-fee heap keeps in that unsorted order, and returns the hashes by fee cap.
func addBaseFeeTxnsInHeapOrder(t *testing.T, ctx context.Context, pool *TxPool, senders [][20]byte) map[uint64][32]byte {
	feeCaps := []uint64{190_000, 170_000, 180_000, 1_000}
	byFeeCap := map[uint64][32]byte{}
	for i, feeCap := range feeCaps {
		slot := newTestTxnSlot(5, 0, feeCap, feeCap, 100_000)
		slot.IDHash[0] = byte(i + 1)
		byFeeCap[feeCap] = slot.IDHash
		var txns TxnSlots
		txns.Append(slot, senders[i][:], true)
		_, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
	}
	heapOrder := make([]uint64, 0, len(feeCaps))
	for _, mt := range pool.baseFee.best.ms {
		heapOrder = append(heapOrder, mt.minFeeCap.Uint64())
	}
	require.Equal(t, feeCaps, heapOrder, "the base-fee heap must not be sorted for this test")
	return byFeeCap
}

func TestNewPeerAnnouncementsLimitTakesBestBaseFeeTxns(t *testing.T) {
	cfg := txpoolcfg.DefaultConfig
	cfg.NewPeerAnnouncementsLimit = 2
	ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, 4)
	byFeeCap := addBaseFeeTxnsInHeapOrder(t, ctx, pool, senders)

	require.Equal(t, [][32]byte{byFeeCap[190_000], byFeeCap[180_000]}, announcedHashes(t, pool))
}

func TestNewPeerAnnouncementsSkipUnvalidatedRemoteTxns(t *testing.T) {
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	gapped := newTestTxnSlot(9, 0, 300_000, 300_000, 100_000)
	gapped.IDHash[0] = 0x01
	var txns TxnSlots
	txns.Append(gapped, sender[:], false)
	pool.AddRemoteTxns(ctx, txns, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	require.Len(t, pool.unprocessedRemoteTxns.Txns, 1)

	require.Empty(t, announcedHashes(t, pool))
}

func TestBestOfWithoutSlotsDoesNotAllocate(t *testing.T) {
	txns := []*metaTxn{{}, {}, {}}
	allocs := testing.AllocsPerRun(10, func() {
		require.Empty(t, bestOfSlice(txns, uint256.Int{}, 0))
		require.Empty(t, bestOfHeap(txns, uint256.Int{}, 0))
	})
	require.Zero(t, allocs)
}

func TestNewPeerAnnouncementsLastSlotKeepsSenderNonceOrder(t *testing.T) {
	cfg := txpoolcfg.DefaultConfig
	cfg.NewPeerAnnouncementsLimit = 1
	ctx, pool, sender := newAnnouncementTestPool(t, cfg)
	feeCap := uint64(announcementTestBaseFee - 1)
	next := newTestTxnSlot(6, 0, feeCap, feeCap, 100_000)
	next.IDHash[0] = 0x06
	first := newTestTxnSlot(5, 0, feeCap, feeCap, 100_000)
	first.IDHash[0] = 0x05

	var txns TxnSlots
	txns.Append(next, sender[:], true)
	_, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.NoError(t, pool.OnNewBlock(ctx, announcementTestBlock(1, 1_000_000), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	txns = TxnSlots{}
	txns.Append(first, sender[:], true)
	_, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, 2, pool.baseFee.Len())
	require.Less(t, pool.byHash[string(next.IDHash[:])].timestamp, pool.byHash[string(first.IDHash[:])].timestamp,
		"the later nonce must arrive first for this test")

	require.Equal(t, [][32]byte{first.IDHash}, announcedHashes(t, pool))
}

func TestNewPeerAnnouncementsBaseFeeBestFirst(t *testing.T) {
	for _, limit := range []uint64{4, 4096, 0} {
		cfg := txpoolcfg.DefaultConfig
		cfg.NewPeerAnnouncementsLimit = limit
		ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, 4)
		byFeeCap := addBaseFeeTxnsInHeapOrder(t, ctx, pool, senders)

		want := [][32]byte{byFeeCap[190_000], byFeeCap[180_000], byFeeCap[170_000], byFeeCap[1_000]}
		require.Equal(t, want, announcedHashes(t, pool), "limit %d", limit)
	}
}

func TestBestOfHeapMatchesSortAndKeepsHeap(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	pool := NewSubPool(BaseFeeSubPool, 1_000)
	for i := range 500 {
		mt := newMetaTxn(newTestTxnSlot(uint64(i), uint64(i), 1, 1, 21_000), false, rng.Uint64N(10))
		mt.minFeeCap.SetUint64(rng.Uint64N(20))
		mt.nonceDistance = rng.Uint64N(5)
		pool.Add(mt, "test", log.New())
	}
	heapOrder := slices.Clone(pool.best.ms)
	sorted := slices.Clone(heapOrder)
	slices.SortFunc(sorted, compareBest(pool.best.pendingBaseFee))
	keys := func(txns []*metaTxn) [][3]uint64 {
		out := make([][3]uint64, len(txns))
		for i, mt := range txns {
			out[i] = [3]uint64{mt.minFeeCap.Uint64(), mt.nonceDistance, mt.timestamp}
		}
		return out
	}
	for _, n := range []int{1, 2, 7, 64, 499, 500} {
		best := bestOfHeap(pool.best.ms, pool.best.pendingBaseFee, n)
		require.Equal(t, keys(sorted[:n]), keys(best), "n %d", n)
		require.Equal(t, heapOrder, pool.best.ms, "n %d", n)
		for i, mt := range pool.best.ms {
			require.Equal(t, i, mt.bestIndex)
		}
	}
}

func TestBestOfSliceSortsACopyOfAnUnsortedSlice(t *testing.T) {
	txns := make([]*metaTxn, 0, 4)
	for _, feeCap := range []uint64{170, 190, 1, 180} {
		mt := newMetaTxn(newTestTxnSlot(5, feeCap, 1, 1, 21_000), false, 0)
		mt.currentSubPool = BaseFeeSubPool
		mt.minFeeCap.SetUint64(feeCap)
		txns = append(txns, mt)
	}
	unsorted := slices.Clone(txns)

	best := bestOfSlice(txns, uint256.Int{}, 2)
	require.Equal(t, []*metaTxn{txns[1], txns[3]}, best)
	require.Equal(t, unsorted, txns)

	slices.SortFunc(txns, compareBest(uint256.Int{}))
	sorted := bestOfSlice(txns, uint256.Int{}, 4)
	require.Same(t, &txns[0], &sorted[0], "a sorted slice is returned without a copy")
}

type failingReadCache struct {
	kvcache.Cache
	err error
}

func (c failingReadCache) View(ctx context.Context, tx kv.TemporalTx) (kvcache.CacheView, error) {
	view, err := c.Cache.View(ctx, tx)
	if err != nil {
		return nil, err
	}
	return failingFrameCacheView{CacheView: view, err: c.err}, nil
}

func TestNewPeerAnnouncementsWaitForFailedBlockUpdate(t *testing.T) {
	cfg := txpoolcfg.DefaultConfig
	cfg.NewPeerAnnouncementsLimit = 1
	ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, 2)
	feeCap := uint64(announcementTestBaseFee - 1)
	large := newTestTxnSlot(5, 0, feeCap, feeCap, 999_750)
	large.IDHash[0] = 1
	small := newTestTxnSlot(5, 0, feeCap-1, feeCap-1, 21_000)
	small.IDHash[0] = 2
	for i, slot := range []*TxnSlot{large, small} {
		var txns TxnSlots
		txns.Append(slot, senders[i][:], true)
		_, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
	}
	require.Equal(t, [][32]byte{large.IDHash}, announcedHashes(t, pool))

	change := announcementTestBlock(1, 999_500, fundedAccountChange(senders[1]))
	readErr := errors.New("account read failed")
	cache := pool._stateCache
	pool._stateCache = failingReadCache{Cache: cache, err: readErr}
	require.ErrorIs(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}), readErr)
	types, sizes, hashes, ok := pool.announcementsForNewPeers()
	require.False(t, ok)
	require.Empty(t, types)
	require.Empty(t, sizes)
	require.Empty(t, hashes)

	pool._stateCache = cache
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, [][32]byte{small.IDHash}, announcedHashes(t, pool))
}

// A peer waits while the state view is stale and gets the announcement once after recovery, even if it reconnected.
func TestSyncNewPeersKeepsPeersWhileStateIsStale(t *testing.T) {
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	pending := addAnnouncementTestTxns(t, ctx, pool, sender, 1, 0)
	sentryServer := sentryproto.NewMockSentryServer(gomock.NewController(t))
	var sent []*sentryproto.SendMessageByIdRequest
	sentryServer.EXPECT().SendMessageById(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, r *sentryproto.SendMessageByIdRequest) (*sentryproto.SentPeers, error) {
			sent = append(sent, r)
			return &sentryproto.SentPeers{}, nil
		}).AnyTimes()
	sentryServer.EXPECT().PeerById(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, r *sentryproto.PeerByIdRequest) (*sentryproto.PeerByIdReply, error) {
			return &sentryproto.PeerByIdReply{Peer: &typesproto.PeerInfo{Id: r.PeerId.String(), Caps: []string{"eth/68"}}}, nil
		}).AnyTimes()
	sentryClient, err := direct.NewSentryClientDirect(direct.ETH68, NewMockSentry(ctx, sentryServer))
	require.NoError(t, err)
	var wg sync.WaitGroup
	pool.p2pSender = NewSend(ctx, []sentryproto.SentryClient{sentryClient}, log.New(), WithP2PSenderWg(&wg))

	peerID := [64]byte{1}
	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512(peerID))
	pool.MarkStateStale()
	pool.syncNewPeers()
	require.Len(t, pool.recentlyConnectedPeers.peers, 1, "kept while the state view is stale")
	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512(peerID))
	require.Len(t, pool.recentlyConnectedPeers.peers, 1, "a reconnect while waiting")

	require.NoError(t, pool.OnNewBlock(ctx, announcementTestBlock(1, 1_000_000, fundedAccountChange(sender)), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	wg.Add(1)
	pool.syncNewPeers()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the new-peer sync sent nothing")
	}
	require.Len(t, sent, 1)
	require.Equal(t, peerID, gointerfaces.ConvertH512ToHash(sent[0].PeerId))
	require.Equal(t, sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68, sent[0].Data.Id)
	require.True(t, bytes.Contains(sent[0].Data.Data, pending[0][:]))
	require.Empty(t, pool.recentlyConnectedPeers.peers)
}

func TestSyncNewPeersDropsDisconnectedPeers(t *testing.T) {
	_, pool, _ := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	gone, kept := [64]byte{1}, [64]byte{2}
	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512(gone))
	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512(kept))
	pool.MarkStateStale()
	pool.syncNewPeers()

	pool.PeerDisconnected(nil, gointerfaces.ConvertHashToH512(gone))
	require.Equal(t, map[fetchPeer]struct{}{{nil, kept}: {}}, pool.recentlyConnectedPeers.peers)

	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512(gone))
	require.Len(t, pool.recentlyConnectedPeers.peers, 2, "a peer that connects again waits again")
}

func waitingPeers(p *TxPool) int {
	l := p.recentlyConnectedPeers
	l.lock.Lock()
	defer l.lock.Unlock()
	return len(l.peers)
}

type namedSentry struct {
	sentryproto.SentryClient
	_ int
}

func TestPeerWaitsWhileConnectedThroughAnotherSentry(t *testing.T) {
	ctx, pool, _ := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	f := NewFetch(ctx, nil, pool, nil, nil, *uint256.NewInt(1), log.New())
	a, b := &namedSentry{}, &namedSentry{}
	id := gointerfaces.ConvertHashToH512([64]byte{1})
	require.NoError(t, f.handleNewPeer(a, &sentryproto.PeerEvent{PeerId: id, EventId: sentryproto.PeerEvent_Connect}))
	require.NoError(t, f.handleNewPeer(b, &sentryproto.PeerEvent{PeerId: id, EventId: sentryproto.PeerEvent_Connect}))
	require.NoError(t, f.handleNewPeer(a, &sentryproto.PeerEvent{PeerId: id, EventId: sentryproto.PeerEvent_Disconnect}))
	require.Equal(t, 1, waitingPeers(pool))
	require.NoError(t, f.handleNewPeer(b, &sentryproto.PeerEvent{PeerId: id, EventId: sentryproto.PeerEvent_Disconnect}))
	require.Zero(t, waitingPeers(pool))
}

// peerEventsSentry serves events, then ends the PeerEvents stream.
type peerEventsSentry struct {
	sentryproto.SentryClient
	events []*sentryproto.PeerEvent
}

func (s *peerEventsSentry) PeerEvents(ctx context.Context, _ *sentryproto.PeerEventsRequest, _ ...grpc.CallOption) (sentryproto.Sentry_PeerEventsClient, error) {
	server, client := libsentry.NewSentryStream[*sentryproto.PeerEvent](ctx)
	for _, event := range s.events {
		if err := server.Send(event); err != nil {
			return nil, err
		}
	}
	server.Err(errors.New("stream ended"))
	return client, nil
}

// A disconnect sent while a sentry's PeerEvents stream is down is lost, and the next stream replays only the current
// connections, so the sentry's waiting peers leave the list when its stream ends.
func TestWaitingPeersOfASentryLeaveWhenItsPeerEventsStreamEnds(t *testing.T) {
	ctx, pool, _ := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	f := NewFetch(ctx, nil, pool, nil, nil, *uint256.NewInt(1), log.New())
	a := &peerEventsSentry{events: []*sentryproto.PeerEvent{
		{PeerId: gointerfaces.ConvertHashToH512([64]byte{1}), EventId: sentryproto.PeerEvent_Connect},
	}}
	b := &namedSentry{}
	require.NoError(t, f.handleNewPeer(b, &sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512([64]byte{2}), EventId: sentryproto.PeerEvent_Connect}))

	require.Error(t, f.receivePeer(a))

	require.Equal(t, 1, waitingPeers(pool), "only the waiting peer of the other sentry stays")
	_, ok := pool.recentlyConnectedPeers.peers[fetchPeer{b, [64]byte{2}}]
	require.True(t, ok)
}

func TestPeerStreamRestartClearsOnlyItsOwnRetries(t *testing.T) {
	ctx, pool, _ := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	f := NewFetch(ctx, nil, pool, nil, nil, *uint256.NewInt(1), log.New())
	a, b := sentryproto.NewMockSentryClient(gomock.NewController(t)), &namedSentry{}
	id := [64]byte{1}
	lost, other := fetchPeer{a, id}, fetchPeer{b, id}
	for _, peer := range []fetchPeer{lost, other} {
		require.NoError(t, f.handleNewPeer(peer.sentry, &sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512(id), EventId: sentryproto.PeerEvent_Connect}))
		f.retriesOutstanding[peer] = []retrySlot{{id: 2, sent: f.now()}}
	}
	for i, queue := range []*[]pendingFetch{&f.pending, &f.waiting} {
		h := [32]byte{byte(i)}
		r := &fetchRequest{at: f.now()}
		f.requested.Set(h[:], r)
		f.addAlternate(r, lost)
		f.addAlternate(r, other)
		*queue = append(*queue, pendingFetch{h, r.at})
	}
	// Both the disconnect and a different peer's reconnect can be lost.
	rejoined := fetchPeer{a, [64]byte{2}}
	f.dropAlternate(rejoined)
	connect := &sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512(rejoined.peerID), EventId: sentryproto.PeerEvent_Connect}
	events, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](ctx)
	for range libsentry.MessagesQueueSize / 2 {
		require.NoError(t, events.Send(&sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512(id), EventId: sentryproto.PeerEvent_Disconnect}))
	}
	require.Error(t, events.Send(connect))
	f.waitingReady = false
	a.EXPECT().PeerEvents(gomock.Any(), gomock.Any()).Return(stream, nil)
	require.Equal(t, codes.ResourceExhausted, status.Code(f.receivePeer(a)))
	require.Equal(t, 1, waitingPeers(pool))
	require.NotContains(t, f.retriesOutstanding, lost)
	require.Len(t, f.retriesOutstanding[other], 1)
	require.True(t, f.waitingReady)
	require.Equal(t, map[fetchPeer]int{other: 2}, f.alternatesOf)
	for _, p := range []pendingFetch{f.pending[0], f.waiting[0]} {
		r, ok := f.requested.Get(p.hash[:])
		require.True(t, ok)
		f.addAlternate(r, lost) // buffered before the missing disconnect
		require.Equal(t, []fetchPeer{other}, r.alternates)
	}
	replay, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](ctx)
	require.NoError(t, replay.Send(connect))
	defer replay.Close()
	a.EXPECT().PeerEvents(gomock.Any(), gomock.Any()).Return(stream, nil)
	f.wg = new(sync.WaitGroup)
	f.wg.Add(1)
	done := make(chan error, 1)
	go func() { done <- f.receivePeer(a) }()
	f.wg.Wait()
	require.Equal(t, 2, waitingPeers(pool))
	r, _ := f.requested.Get(f.pending[0].hash[:])
	f.addAlternate(r, rejoined)
	f.addAlternate(r, lost)
	require.Equal(t, []fetchPeer{other, rejoined}, r.alternates)
	replay.Close()
	require.ErrorIs(t, <-done, io.EOF)
	require.Equal(t, 1, waitingPeers(pool))
	require.Equal(t, []fetchPeer{other}, r.alternates)
}

func TestRecentlyConnectedPeersListsAPeerOnce(t *testing.T) {
	var l recentlyConnectedPeers
	a, b := &namedSentry{}, &namedSentry{}
	id := [64]byte{1}
	l.AddPeer(a, gointerfaces.ConvertHashToH512(id))
	l.AddPeer(b, gointerfaces.ConvertHashToH512(id))
	l.AddPeer(a, gointerfaces.ConvertHashToH512(id))
	taken := l.Take()
	require.Zero(t, l.Len())
	l.AddPeer(a, gointerfaces.ConvertHashToH512([64]byte{2}))
	require.Len(t, taken, 2, "a peer listed after Take waits for the next one")
	require.Equal(t, 1, l.Len())
	peers := distinctPeerIDs(taken)
	require.Len(t, peers, 1, "a peer connected through two sentries is taken once")
	require.Equal(t, id, gointerfaces.ConvertH512ToHash(peers[0]))
}

func TestPeersDoNotWaitWithoutGossip(t *testing.T) {
	pool := &TxPool{cfg: txpoolcfg.Config{NoGossip: true}, recentlyConnectedPeers: &recentlyConnectedPeers{}}
	pool.AddNewGoodPeer(nil, gointerfaces.ConvertHashToH512([64]byte{1}))
	require.Zero(t, waitingPeers(pool))
}

// Restored txns were announced to no peer, so their next entry into pending announces them.
func TestRestoredTxnsAreAnnouncedWhenTheyReturnToPending(t *testing.T) {
	cfg := txpoolcfg.DefaultConfig
	cfg.NewPeerAnnouncementsLimit = 1
	ctx, pool, sender := newAnnouncementTestPool(t, cfg)
	var stored [][32]byte
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		for nonce := uint64(5); nonce < 8; nonce++ {
			txn := newTestTxnSlot(nonce, 0, 300_000, 300_000, 100_000)
			var encoded bytes.Buffer
			if err := txn.Txn.MarshalBinary(&encoded); err != nil {
				return err
			}
			hash := txn.Txn.Hash()
			stored = append(stored, hash)
			if err := tx.Put(kv.PoolTransaction, hash[:], append(sender[:], encoded.Bytes()...)); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, pool.fromDB(ctx))
	require.Equal(t, len(stored), pool.pending.Len())

	highBaseFee := announcementTestBlock(1, 1_000_000, fundedAccountChange(sender))
	highBaseFee.PendingBlockBaseFee = 400_000
	require.NoError(t, pool.OnNewBlock(ctx, highBaseFee, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, len(stored), pool.baseFee.Len())
	require.NoError(t, pool.OnNewBlock(ctx, announcementTestBlock(2, 1_000_000, fundedAccountChange(sender)), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, len(stored), pool.pending.Len())

	var announced [][32]byte
	for len(pool.newPendingTxns) > 0 {
		hashes := (<-pool.newPendingTxns).hashes
		for i := 0; i < len(hashes); i += 32 {
			announced = append(announced, [32]byte(hashes[i:i+32]))
		}
	}
	require.ElementsMatch(t, stored, announced)
}
