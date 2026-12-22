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

package p2p

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/execution/p2p/p2pcfg"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

// stubBbdFetcher serves the initial-header backward fetch and counts calls so tests can assert fail-fast behaviour.
type stubBbdFetcher struct {
	initialHeader         *types.Header
	headersBackwardsCalls atomic.Int64
}

func (s *stubBbdFetcher) FetchHeaders(context.Context, uint64, uint64, *PeerId, ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	return FetcherResponse[[]*types.Header]{}, errors.New("not implemented")
}

func (s *stubBbdFetcher) FetchHeadersBackwards(_ context.Context, hash common.Hash, amount uint64, _ *PeerId, _ ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	s.headersBackwardsCalls.Add(1)
	if amount == 1 && hash == s.initialHeader.Hash() {
		return FetcherResponse[[]*types.Header]{Data: []*types.Header{s.initialHeader}}, nil
	}
	return FetcherResponse[[]*types.Header]{}, errors.New("unexpected backward header fetch")
}

func (s *stubBbdFetcher) FetchBodies(context.Context, []*types.Header, *PeerId, ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	return FetcherResponse[[]*types.Body]{}, errors.New("not implemented")
}

func (s *stubBbdFetcher) FetchBlocksBackwardsByHash(context.Context, common.Hash, uint64, *PeerId, ...FetcherOption) (FetcherResponse[[]*types.Block], error) {
	return FetcherResponse[[]*types.Block]{}, errors.New("not implemented")
}

type stubBbdHeaderReader struct{}

func (stubBbdHeaderReader) HeaderByHash(context.Context, common.Hash) (*types.Header, error) {
	return nil, nil
}

func newTestBbd(t *testing.T, fetcher Fetcher) *BackwardBlockDownloader {
	t.Helper()
	logger := testlog.Logger(t, log.LvlCrit)
	peerTracker := NewPeerTracker(logger, nil)
	peerTracker.PeerConnected(PeerIdFromUint64(1))
	return NewBackwardBlockDownloader(logger, fetcher, peerTracker, t.TempDir())
}

// EL behind the requested header by more than the limit: fail-fast at initial-header step.
func TestBackwardBlockDownloader_GapBehindCurrentHead_FailsFast(t *testing.T) {
	initialHeader := &types.Header{Number: *uint256.NewInt(500)}
	fetcher := &stubBbdFetcher{initialHeader: initialHeader}
	bbd := newTestBbd(t, fetcher)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	feed, err := bbd.DownloadBlocksBackwards(
		ctx, initialHeader.Hash(), stubBbdHeaderReader{},
		WithChainLengthLimit(96),
		WithChainLengthCurrentHead(100),
	)
	require.NoError(t, err)

	_, err = feed.Next(ctx)
	require.ErrorIs(t, err, ErrChainLengthExceedsLimit)
	require.EqualValues(t, 1, fetcher.headersBackwardsCalls.Load(),
		"should fail-fast at the initial-header check without fetching a header batch")
}

type bodyServingBbdFetcher struct {
	stubBbdFetcher
}

func (s *bodyServingBbdFetcher) FetchBodies(_ context.Context, headers []*types.Header, _ *PeerId, _ ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	bodies := make([]*types.Body, len(headers))
	for i := range bodies {
		bodies[i] = &types.Body{Withdrawals: types.Withdrawals{}}
	}
	return FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

type fixedHeaderReader struct {
	header *types.Header
}

func (r fixedHeaderReader) HeaderByHash(_ context.Context, hash common.Hash) (*types.Header, error) {
	if hash == r.header.Hash() {
		return r.header, nil
	}
	return nil, nil
}

type countingBALFetcher struct {
	calls atomic.Int64
}

func (s *countingBALFetcher) Fetch(_ context.Context, reqs []BALRequest, _ *PeerId, _ []PeerId, _ time.Duration, _ time.Duration) (map[common.Hash]*types.BlockAccessListSidecar, []PeerId) {
	s.calls.Add(1)
	return nil, nil
}

func (*countingBALFetcher) Penalize(context.Context, []PeerId) {}

type retryingBbdFetcher struct {
	bodyServingBbdFetcher
	balStarted <-chan struct{}
	peers      []PeerId
}

func (s *retryingBbdFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	s.peers = append(s.peers, *peerId)
	if len(s.peers) == 1 {
		<-s.balStarted
		return FetcherResponse[[]*types.Body]{}, NewErrMissingBodies(headers)
	}
	return s.bodyServingBbdFetcher.FetchBodies(ctx, headers, peerId, opts...)
}

type balFetcherFunc func(context.Context, []BALRequest) map[common.Hash]*types.BlockAccessListSidecar

func (f balFetcherFunc) Fetch(ctx context.Context, reqs []BALRequest, _ *PeerId, _ []PeerId, _ time.Duration, _ time.Duration) (map[common.Hash]*types.BlockAccessListSidecar, []PeerId) {
	return f(ctx, reqs), nil
}

func (balFetcherFunc) Penalize(context.Context, []PeerId) {}

func TestBackwardBlockDownloader_DiscardsBALWithInvalidBlockAccessIndex(t *testing.T) {
	bal := types.NewBlockAccessListSidecar(types.BlockAccessList{{
		Address:      common.Address{1},
		NonceChanges: []*types.NonceChange{{Index: 2, Value: 1}},
	}})
	gasLimit := uint64(types.BalItemCost)
	require.NoError(t, bal.ValidateForHeader(gasLimit))
	require.ErrorIs(t, bal.ValidateForBlock(gasLimit, 0), types.ErrInvalidBlockAccessList)
	balHash, err := bal.Hash()
	require.NoError(t, err)
	withdrawalsHash := empty.RootHash
	header := &types.Header{
		Number:              *uint256.NewInt(1),
		GasLimit:            gasLimit,
		TxHash:              empty.RootHash,
		UncleHash:           empty.UncleHash,
		WithdrawalsHash:     &withdrawalsHash,
		BlockAccessListHash: &balHash,
	}
	bbd := newTestBbd(t, &bodyServingBbdFetcher{})
	bbd.balFetcher = balFetcherFunc(func(_ context.Context, _ []BALRequest) map[common.Hash]*types.BlockAccessListSidecar {
		return map[common.Hash]*types.BlockAccessListSidecar{header.Hash(): bal}
	})
	feed := BbdResultFeed{ch: make(chan BlockBatchResult, 1)}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	require.NoError(t, bbd.downloadBlocksForHeaders(t.Context(), []*types.Header{header}, peersContext{}, applyBbdOptions(p2pcfg.DefaultBlockDownload), ticker, feed))
	batch, err := feed.Next(t.Context())
	require.NoError(t, err)
	require.Len(t, batch.Blocks, 1)
	require.Equal(t, header.Hash(), batch.Blocks[0].Hash())
	require.Nil(t, batch.Blocks[0].BlockAccessListSidecar())
}

// delayedBodyFetcher serves bodies after a per-peer delay and counts the body
// fetches that have returned.
type delayedBodyFetcher struct {
	bodyServingBbdFetcher
	delay    map[PeerId]time.Duration
	returned atomic.Int32
}

func (s *delayedBodyFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	defer s.returned.Add(1)
	time.Sleep(s.delay[*peerId])
	return s.bodyServingBbdFetcher.FetchBodies(ctx, headers, peerId, opts...)
}

func TestBackwardBlockDownloader_PenalizesBadBALPeersAfterBodyFetches(t *testing.T) {
	runBALFetcherCase(t, "two peers", func(t *testing.T, test *messageListenerTest) {
		test.sentryClient.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, req *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				var packet eth.GetBlockAccessListsPacket66
				require.NoError(t, rlp.DecodeBytes(req.Data.Data, &packet))
				entries := make([]rlp.RawValue, len(packet.GetBlockAccessListsPacket))
				for i := range entries {
					entries[i] = rlp.RawValue{0xc0}
				}
				test.sendBlockAccessLists(t, PeerIdFromH512(req.PeerId), packet.RequestId, entries)
				return &sentryproto.SentPeers{Peers: []*typesproto.H512{req.PeerId}}, nil
			}).
			AnyTimes()
		peer1, peer2 := *PeerIdFromUint64(1), *PeerIdFromUint64(2)
		bodies := &delayedBodyFetcher{delay: map[PeerId]time.Duration{peer1: time.Second, peer2: 2 * time.Second}}
		var mu sync.Mutex
		var penalized, early []PeerId
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, req *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				assert.NoError(t, ctx.Err())
				deadline, hasDeadline := ctx.Deadline()
				assert.True(t, hasDeadline)
				assert.Equal(t, p2pcfg.DefaultBlockDownload.BALsRequestTimeout, time.Until(deadline))
				mu.Lock()
				defer mu.Unlock()
				peerId := *PeerIdFromH512(req.PeerId)
				penalized = append(penalized, peerId)
				if bodies.returned.Load() < 2 {
					early = append(early, peerId)
				}
				return &emptypb.Empty{}, nil
			}).
			AnyTimes()
		bbd := newTestBbd(t, bodies)
		bbd.peerTracker.PeerConnected(&peer2)
		bbd.balFetcher = NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, test.messageListener))
		balHash := common.HexToHash("0xbb")
		feed := BbdResultFeed{ch: make(chan BlockBatchResult, 1)}
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		require.NoError(t, bbd.downloadBlocksForHeaders(test.ctx, newTestHeaderChain(2, &balHash), peersContext{}, applyBbdOptions(p2pcfg.DefaultBlockDownload), ticker, feed))
		batch, err := feed.Next(test.ctx)
		require.NoError(t, err)
		require.Len(t, batch.Blocks, 2)
		require.ElementsMatch(t, []PeerId{peer1, peer2}, penalized)
		require.Empty(t, early, "peers penalized before every body fetch of the round returned")
	})
}

type stalledPenaltyBALFetcher struct{}

func (stalledPenaltyBALFetcher) Fetch(_ context.Context, _ []BALRequest, peerId *PeerId, _ []PeerId, _ time.Duration, _ time.Duration) (map[common.Hash]*types.BlockAccessListSidecar, []PeerId) {
	return nil, []PeerId{*peerId}
}

func (stalledPenaltyBALFetcher) Penalize(ctx context.Context, _ []PeerId) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Hour):
	}
}

func TestBackwardBlockDownloader_BoundsBALPenaltyWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bbd := newTestBbd(t, &bodyServingBbdFetcher{})
		bbd.balFetcher = stalledPenaltyBALFetcher{}
		balHash := common.HexToHash("0xbb")
		feed := BbdResultFeed{ch: make(chan BlockBatchResult, 1)}
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		config := applyBbdOptions(p2pcfg.DefaultBlockDownload)
		start := time.Now()
		require.NoError(t, bbd.downloadBlocksForHeaders(t.Context(), newTestHeaderChain(1, &balHash), peersContext{}, config, ticker, feed))
		require.LessOrEqual(t, time.Since(start), config.BALsRequestTimeout, "a stalled penalty call holds the round's bodies")
	})
}

type badOnceBALFetcher struct {
	bad       PeerId
	fetched   chan struct{}
	penalized []PeerId
}

func (f *badOnceBALFetcher) Fetch(context.Context, []BALRequest, *PeerId, []PeerId, time.Duration, time.Duration) (map[common.Hash]*types.BlockAccessListSidecar, []PeerId) {
	select {
	case <-f.fetched:
		return nil, nil
	default:
		close(f.fetched)
		return nil, []PeerId{f.bad}
	}
}

func (f *badOnceBALFetcher) Penalize(_ context.Context, peerIds []PeerId) {
	f.penalized = append(f.penalized, peerIds...)
}

func TestBackwardBlockDownloader_PenalizesBadBALPeersOfFailedBodyBatch(t *testing.T) {
	peer2 := *PeerIdFromUint64(2)
	balFetcher := &badOnceBALFetcher{bad: peer2, fetched: make(chan struct{})}
	bodies := &retryingBbdFetcher{balStarted: balFetcher.fetched}
	bbd := newTestBbd(t, bodies)
	bbd.peerTracker.PeerConnected(&peer2)
	bbd.balFetcher = balFetcher
	balHash := common.HexToHash("0xbb")
	feed := BbdResultFeed{ch: make(chan BlockBatchResult, 1)}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	require.NoError(t, bbd.downloadBlocksForHeaders(t.Context(), newTestHeaderChain(1, &balHash), peersContext{}, applyBbdOptions(p2pcfg.DefaultBlockDownload), ticker, feed))
	require.Len(t, bodies.peers, 2)
	require.Equal(t, []PeerId{peer2}, balFetcher.penalized)
}

func TestBackwardBlockDownloader_CancelsBALFetchOnBodyFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{})
		var balCalls int
		bal := types.NewBlockAccessListSidecar(types.BlockAccessList{{Address: common.Address{1}}})
		balHash, err := bal.Hash()
		require.NoError(t, err)
		balFetcher := balFetcherFunc(func(ctx context.Context, reqs []BALRequest) map[common.Hash]*types.BlockAccessListSidecar {
			balCalls++
			if balCalls == 1 {
				close(started)
				<-ctx.Done()
				err = ctx.Err()
				return nil
			}
			return map[common.Hash]*types.BlockAccessListSidecar{reqs[0].Hash: bal}
		})
		fetcher := &retryingBbdFetcher{balStarted: started}
		bbd := newTestBbd(t, fetcher)
		bbd.peerTracker.PeerConnected(PeerIdFromUint64(2))
		bbd.balFetcher = balFetcher
		withdrawalsHash := empty.RootHash
		header := &types.Header{
			Number:              *uint256.NewInt(1),
			GasLimit:            types.BalItemCost,
			TxHash:              empty.RootHash,
			UncleHash:           empty.UncleHash,
			WithdrawalsHash:     &withdrawalsHash,
			BlockAccessListHash: &balHash,
		}
		feed := BbdResultFeed{ch: make(chan BlockBatchResult, 1)}
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		result := make(chan error, 1)
		go func() {
			result <- bbd.downloadBlocksForHeaders(ctx, []*types.Header{header}, peersContext{}, applyBbdOptions(p2pcfg.DefaultBlockDownload), ticker, feed)
		}()
		synctest.Wait()
		select {
		case err := <-result:
			require.NoError(t, err)
		default:
			t.Fatal("body retry is still waiting for the failed batch's BAL fetch")
		}
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, ctx.Err())
		require.Equal(t, 2, balCalls)
		require.Len(t, fetcher.peers, 2)
		require.NotEqual(t, fetcher.peers[0], fetcher.peers[1])
		batch, err := feed.Next(ctx)
		require.NoError(t, err)
		require.Len(t, batch.Blocks, 1)
		require.Equal(t, header.Hash(), batch.Blocks[0].Hash())
		require.Same(t, bal, batch.Blocks[0].BlockAccessListSidecar())
	})
}

func newTestHeaderChain(n int, balHash *common.Hash) []*types.Header {
	headers := make([]*types.Header, n)
	parentHash := common.Hash{}
	withdrawalsHash := empty.RootHash
	parentBeaconRoot := common.Hash{}
	requestsHash := common.Hash{}
	var blobGas uint64
	for i := range headers {
		headers[i] = &types.Header{
			Number:                *uint256.NewInt(uint64(i + 1)),
			ParentHash:            parentHash,
			TxHash:                empty.RootHash,
			UncleHash:             empty.UncleHash,
			BaseFee:               uint256.NewInt(1),
			WithdrawalsHash:       &withdrawalsHash,
			BlobGasUsed:           &blobGas,
			ExcessBlobGas:         &blobGas,
			ParentBeaconBlockRoot: &parentBeaconRoot,
			RequestsHash:          &requestsHash,
			BlockAccessListHash:   balHash,
		}
		parentHash = headers[i].Hash()
	}
	return headers
}

func drainBbdFeed(ctx context.Context, t *testing.T, feed BbdResultFeed) int {
	t.Helper()
	var blocks int
	for {
		res, err := feed.Next(ctx)
		require.NoError(t, err)
		if res.Err != nil || res.Blocks == nil {
			require.NoError(t, res.Err)
			return blocks
		}
		blocks += len(res.Blocks)
	}
}

func requireBbdDeliversChain(t *testing.T, fetcher Fetcher, headers []*types.Header, peers uint64) {
	t.Helper()
	logger := testlog.Logger(t, log.LvlCrit)
	peerTracker := NewPeerTracker(logger, nil)
	for i := uint64(1); i <= peers; i++ {
		peerTracker.PeerConnected(PeerIdFromUint64(i))
	}
	bbd := NewBackwardBlockDownloader(logger, NewTrackingFetcher(fetcher, peerTracker), peerTracker, t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	feed, err := bbd.DownloadBlocksBackwards(ctx, headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]}, WithBlocksBatchSize(10))
	require.NoError(t, err)
	require.Equal(t, len(headers)-1, drainBbdFeed(ctx, t, feed))
}

func TestBackwardBlockDownloader_PartialConfigUsesDefaults(t *testing.T) {
	t.Run("partial", func(t *testing.T) {
		headers := newTestHeaderChain(31, nil)
		logger := testlog.Logger(t, log.LvlCrit)
		peerTracker := NewPeerTracker(logger, nil)
		peerTracker.PeerConnected(PeerIdFromUint64(1))
		bbd := NewBackwardBlockDownloader(
			logger,
			&chainServingBbdFetcher{headers: headers},
			peerTracker,
			t.TempDir(),
			WithBlockDownloadConfig(p2pcfg.BlockDownload{BlocksBatchSize: 10}),
		)
		want := p2pcfg.DefaultBlockDownload
		want.BlocksBatchSize = 10
		require.Equal(t, want, bbd.blockDownload)
		feed, err := bbd.DownloadBlocksBackwards(t.Context(), headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]})
		require.NoError(t, err)
		require.Equal(t, len(headers)-1, drainBbdFeed(t.Context(), t, feed))
	})

	t.Run("zero", func(t *testing.T) {
		logger := testlog.Logger(t, log.LvlCrit)
		peerTracker := NewPeerTracker(logger, nil)
		bbd := NewBackwardBlockDownloader(
			logger,
			&chainServingBbdFetcher{},
			peerTracker,
			t.TempDir(),
			WithBlockDownloadConfig(p2pcfg.BlockDownload{}),
		)
		require.Equal(t, p2pcfg.DefaultBlockDownload, bbd.blockDownload)
	})
}

func TestBackwardBlockDownloader_InvalidMaxParallelBodyDownloadsUseDefault(t *testing.T) {
	for _, test := range []struct {
		name  string
		value int
	}{
		{name: "zero", value: 0},
		{name: "negative", value: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			headers := newTestHeaderChain(31, nil)
			logger := testlog.Logger(t, log.LvlCrit)
			peerTracker := NewPeerTracker(logger, nil)
			peerTracker.PeerConnected(PeerIdFromUint64(1))
			bbd := NewBackwardBlockDownloader(
				logger,
				&chainServingBbdFetcher{headers: headers},
				peerTracker,
				t.TempDir(),
				WithBlockDownloadConfig(p2pcfg.BlockDownload{BlocksBatchSize: 10, MaxParallelBodyDownloads: test.value}),
			)
			feed, err := bbd.DownloadBlocksBackwards(t.Context(), headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]})
			require.NoError(t, err)
			require.Equal(t, len(headers)-1, drainBbdFeed(t.Context(), t, feed))
		})
	}
}

func TestBackwardBlockDownloader_InvalidTimeoutsUseDefault(t *testing.T) {
	for _, test := range []struct {
		name string
		set  func(*p2pcfg.BlockDownload)
	}{
		{name: "initial header fetch", set: func(cfg *p2pcfg.BlockDownload) { cfg.InitialHeaderFetchTimeout = -time.Second }},
		{name: "header chain batch fetch", set: func(cfg *p2pcfg.BlockDownload) { cfg.HeaderChainBatchFetchTimeout = -time.Second }},
		{name: "bodies batch fetch", set: func(cfg *p2pcfg.BlockDownload) { cfg.BodiesBatchFetchTimeout = -time.Second }},
		{name: "bals batch fetch", set: func(cfg *p2pcfg.BlockDownload) { cfg.BALsBatchFetchTimeout = -time.Second }},
		{name: "bals request", set: func(cfg *p2pcfg.BlockDownload) { cfg.BALsRequestTimeout = -time.Second }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := p2pcfg.BlockDownload{BlocksBatchSize: 10}
			test.set(&cfg)
			logger := testlog.Logger(t, log.LvlCrit)
			peerTracker := NewPeerTracker(logger, nil)
			bbd := NewBackwardBlockDownloader(logger, &stubBbdFetcher{}, peerTracker, t.TempDir(), WithBlockDownloadConfig(cfg))
			want := p2pcfg.DefaultBlockDownload
			want.BlocksBatchSize = 10
			require.Equal(t, want, bbd.blockDownload)
		})
	}
}

func TestBackwardBlockDownloader_LargeBlocksBatchSizeDoesNotPanic(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	logger := testlog.Logger(t, log.LvlCrit)
	peerTracker := NewPeerTracker(logger, nil)
	peerTracker.PeerConnected(PeerIdFromUint64(1))
	bbd := NewBackwardBlockDownloader(
		logger,
		&chainServingBbdFetcher{headers: headers},
		peerTracker,
		t.TempDir(),
		WithBlockDownloadConfig(p2pcfg.BlockDownload{BlocksBatchSize: math.MaxUint64}),
	)
	feed, err := bbd.DownloadBlocksBackwards(t.Context(), headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]})
	require.NoError(t, err)
	require.Equal(t, len(headers)-1, drainBbdFeed(t.Context(), t, feed))
}

// A persistent full BAL deficit must not fail the download: the blocks are
// delivered BAL-less for bare execution.
func TestBackwardBlockDownloader_DeliversBlocksDespitePersistentBALDeficit(t *testing.T) {
	balHash := common.HexToHash("0xbb")
	headers := newTestHeaderChain(130, &balHash)
	initial := headers[len(headers)-1]
	fetcher := &chainServingBbdFetcher{headers: headers}
	balFetcher := &countingBALFetcher{}
	logger := testlog.Logger(t, log.LvlCrit)
	peerTracker := NewPeerTracker(logger, nil)
	peerTracker.PeerConnected(PeerIdFromUint64(1))
	bbd := NewBackwardBlockDownloader(logger, fetcher, peerTracker, t.TempDir(), WithBALFetcher(balFetcher))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	feed, err := bbd.DownloadBlocksBackwards(ctx, initial.Hash(), fixedHeaderReader{headers[0]})
	require.NoError(t, err)
	require.Equal(t, len(headers)-1, drainBbdFeed(ctx, t, feed))
	require.EqualValues(t, 1, balFetcher.calls.Load())
}

// flakyBodyPeerFetcher drops every other body request sent to each flaky peer,
// so a retry on that peer always succeeds.
type flakyBodyPeerFetcher struct {
	chainServingBbdFetcher
	requests map[PeerId]*atomic.Int64
	pageSize int
}

func newFlakyBodyPeerFetcher(headers []*types.Header, flakyPeers ...uint64) *flakyBodyPeerFetcher {
	requests := make(map[PeerId]*atomic.Int64, len(flakyPeers))
	for _, p := range flakyPeers {
		requests[*PeerIdFromUint64(p)] = &atomic.Int64{}
	}
	return &flakyBodyPeerFetcher{chainServingBbdFetcher: chainServingBbdFetcher{headers: headers}, requests: requests}
}

func (s *flakyBodyPeerFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	pageSize := s.pageSize
	if pageSize == 0 {
		pageSize = len(headers)
	}
	var bodies []*types.Body
	for start := 0; start < len(headers); start += pageSize {
		page := headers[start:min(start+pageSize, len(headers))]
		res, err := fetchWithRetry(defaultFetcherConfig.CopyWithOptions(opts...), func() (*FetcherResponse[[]*types.Body], error) {
			if n, ok := s.requests[*peerId]; ok && n.Add(1)%2 == 1 {
				return nil, context.DeadlineExceeded
			}
			res, err := s.chainServingBbdFetcher.FetchBodies(ctx, page, peerId)
			return &res, err
		})
		if err != nil {
			return FetcherResponse[[]*types.Body]{}, err
		}
		bodies = append(bodies, res.Data...)
	}
	return FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

// Every window waits for its slowest body batch, so a peer that let a body
// request time out must not get a batch in the windows that follow.
func TestBackwardBlockDownloader_BodyTimeoutKeepsPeerOutOfLaterWindows(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	fetcher := newFlakyBodyPeerFetcher(headers, 1)
	requireBbdDeliversChain(t, fetcher, headers, 3)
	require.EqualValues(t, 1, fetcher.requests[*PeerIdFromUint64(1)].Load())
}

type chainServingBbdFetcher struct {
	stubBbdFetcher
	headers []*types.Header
}

func (s *chainServingBbdFetcher) FetchHeadersBackwards(_ context.Context, hash common.Hash, amount uint64, _ *PeerId, _ ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	for i, header := range slices.Backward(s.headers) {
		if header.Hash() == hash {
			start := max(i-int(amount)+1, 0)
			return FetcherResponse[[]*types.Header]{Data: s.headers[start : i+1]}, nil
		}
	}
	return FetcherResponse[[]*types.Header]{}, errors.New("unknown header")
}

func (s *chainServingBbdFetcher) FetchBodies(_ context.Context, headers []*types.Header, _ *PeerId, _ ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	bodies := make([]*types.Body, len(headers))
	for i := range bodies {
		bodies[i] = &types.Body{Withdrawals: types.Withdrawals{}}
	}
	return FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

// EL ahead of the requested header by more than the limit (deep reorg backward): fail-fast at initial-header step.
func TestBackwardBlockDownloader_GapAheadOfCurrentHead_FailsFast(t *testing.T) {
	initialHeader := &types.Header{Number: *uint256.NewInt(100)}
	fetcher := &stubBbdFetcher{initialHeader: initialHeader}
	bbd := newTestBbd(t, fetcher)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	feed, err := bbd.DownloadBlocksBackwards(
		ctx, initialHeader.Hash(), stubBbdHeaderReader{},
		WithChainLengthLimit(96),
		WithChainLengthCurrentHead(500),
	)
	require.NoError(t, err)

	_, err = feed.Next(ctx)
	require.ErrorIs(t, err, ErrChainLengthExceedsLimit)
	require.EqualValues(t, 1, fetcher.headersBackwardsCalls.Load(),
		"should fail-fast at the initial-header check without fetching a header batch")
}

// TestBackwardBlockDownloader_NoPeers: a download without a peer fails with
// ErrNoPeers and asks no one; one whose peers lack its first header fails
// with ErrNoPeerHasHeader.
func TestBackwardBlockDownloader_NoPeers(t *testing.T) {
	initialHeader := &types.Header{Number: *uint256.NewInt(500)}
	fetcher := &stubBbdFetcher{initialHeader: initialHeader}
	logger := testlog.Logger(t, log.LvlCrit)
	bbd := NewBackwardBlockDownloader(logger, fetcher, NewPeerTracker(logger, nil), t.TempDir())
	feed, err := bbd.DownloadBlocksBackwards(t.Context(), initialHeader.Hash(), stubBbdHeaderReader{})
	require.NoError(t, err)
	_, err = feed.Next(t.Context())
	require.ErrorIs(t, err, ErrNoPeers)
	require.Zero(t, fetcher.headersBackwardsCalls.Load())

	bbd = newTestBbd(t, fetcher)
	feed, err = bbd.DownloadBlocksBackwards(t.Context(), common.Hash{1}, stubBbdHeaderReader{})
	require.NoError(t, err)
	_, err = feed.Next(t.Context())
	require.ErrorIs(t, err, ErrNoPeerHasHeader)
	require.EqualValues(t, 1, fetcher.headersBackwardsCalls.Load())
}

// timeoutRecordingFetcher serves a chain and records the response timeout of
// each request.
type timeoutRecordingFetcher struct {
	chainServingBbdFetcher
	mu       sync.Mutex
	timeouts []time.Duration
}

func (s *timeoutRecordingFetcher) record(opts []FetcherOption) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timeouts = append(s.timeouts, defaultFetcherConfig.CopyWithOptions(opts...).responseTimeout)
}

func (s *timeoutRecordingFetcher) FetchHeaders(ctx context.Context, start, end uint64, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	s.record(opts)
	return s.chainServingBbdFetcher.FetchHeaders(ctx, start, end, peerId, opts...)
}

func (s *timeoutRecordingFetcher) FetchHeadersBackwards(ctx context.Context, hash common.Hash, amount uint64, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	s.record(opts)
	return s.chainServingBbdFetcher.FetchHeadersBackwards(ctx, hash, amount, peerId, opts...)
}

func (s *timeoutRecordingFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	s.record(opts)
	return s.chainServingBbdFetcher.FetchBodies(ctx, headers, peerId, opts...)
}

// TestBackwardBlockDownloader_RequestTimeout: WithRequestTimeout sets the
// response timeout of every request, the initial header, header batches by hash
// or by number, and body batches; without it each keeps its default.
func TestBackwardBlockDownloader_RequestTimeout(t *testing.T) {
	headers := make([]*types.Header, 6)
	parentHash, withdrawalsHash := common.Hash{}, empty.RootHash
	for i := range headers {
		headers[i] = &types.Header{
			Number:          *uint256.NewInt(uint64(i + 1)),
			ParentHash:      parentHash,
			TxHash:          empty.RootHash,
			UncleHash:       empty.UncleHash,
			BaseFee:         uint256.NewInt(1),
			WithdrawalsHash: &withdrawalsHash,
		}
		parentHash = headers[i].Hash()
	}
	download := func(opts ...BbdOption) []time.Duration {
		fetcher := &timeoutRecordingFetcher{chainServingBbdFetcher: chainServingBbdFetcher{headers: headers}}
		bbd := newTestBbd(t, fetcher)
		feed, err := bbd.DownloadBlocksBackwards(t.Context(), headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]}, append(opts, WithBlocksBatchSize(2))...)
		require.NoError(t, err)
		var blocks int
		for {
			res, err := feed.Next(t.Context())
			require.NoError(t, err)
			if res.Blocks == nil {
				break
			}
			blocks += len(res.Blocks)
		}
		require.Equal(t, len(headers)-1, blocks)
		return fetcher.timeouts
	}

	// The initial header, header batches, then three body batches.
	defaults := download()
	require.Greater(t, len(defaults), 4, "no header batch")
	require.Equal(t, time.Second, defaults[0], "initial header")
	for i, timeout := range defaults[1 : len(defaults)-3] {
		require.Equal(t, 10*time.Second, timeout, "header batch %d", i)
	}
	require.Equal(t, []time.Duration{time.Minute, time.Minute, time.Minute}, defaults[len(defaults)-3:], "body batches")
	bounded := download(WithRequestTimeout(2 * time.Second))
	require.Len(t, bounded, len(defaults))
	for i, timeout := range bounded {
		require.Equal(t, 2*time.Second, timeout, "request %d", i)
	}
}

// With no other peer to take the batch, a timed-out peer must still get a
// second request, as the per-request retry gave it before.
func TestBackwardBlockDownloader_SinglePeerSurvivesBodyTimeout(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	fetcher := newFlakyBodyPeerFetcher(headers, 1)
	requireBbdDeliversChain(t, fetcher, headers, 1)
}

// When fewer peers are left than batches, the batches no peer took in a round
// must still be fetched before the window is delivered.
func TestBackwardBlockDownloader_DeliversWholeWindowWhenPeersRunShort(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	fetcher := newFlakyBodyPeerFetcher(headers, 1, 2)
	requireBbdDeliversChain(t, fetcher, headers, 3)
}

// A batch fetched page by page loses every page when one page fails, so the
// last peer standing must get its per-page retries back.
func TestBackwardBlockDownloader_LastPeerKeepsPerPageRetry(t *testing.T) {
	headers := newTestHeaderChain(11, nil)
	fetcher := newFlakyBodyPeerFetcher(headers, 1)
	fetcher.pageSize = 5
	requireBbdDeliversChain(t, fetcher, headers, 1)
}

type bodyTimeoutFetcher struct {
	chainServingBbdFetcher
	timesOut func(peerId PeerId, fromNum uint64) bool
}

func (s *bodyTimeoutFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	res, err := fetchWithRetry(defaultFetcherConfig.CopyWithOptions(opts...), func() (*FetcherResponse[[]*types.Body], error) {
		if s.timesOut(*peerId, headers[0].Number.Uint64()) {
			return nil, context.DeadlineExceeded
		}
		res, err := s.chainServingBbdFetcher.FetchBodies(ctx, headers, peerId)
		return &res, err
	})
	if err != nil {
		return FetcherResponse[[]*types.Body]{}, err
	}
	return *res, nil
}

// A single body timeout keeps a peer out of the windows that follow, so when
// the remaining peers fail, the last-resort round must try every connected peer.
func TestBackwardBlockDownloader_LastResortRoundTriesPeersMarkedByOldTimeout(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	timedOutOnce := make(map[PeerId]*atomic.Bool, 4)
	for i := uint64(1); i <= 4; i++ {
		timedOutOnce[*PeerIdFromUint64(i)] = &atomic.Bool{}
	}
	fetcher := &bodyTimeoutFetcher{
		chainServingBbdFetcher: chainServingBbdFetcher{headers: headers},
		timesOut: func(peerId PeerId, fromNum uint64) bool {
			if peerId == *PeerIdFromUint64(5) {
				return fromNum >= 21
			}
			return fromNum >= 11 && fromNum <= 20 && timedOutOnce[peerId].CompareAndSwap(false, true)
		},
	}
	requireBbdDeliversChain(t, fetcher, headers, 5)
	for peerId, timedOut := range timedOutOnce {
		require.True(t, timedOut.Load(), peerId.String())
	}
}

type timeoutRecordingBbdFetcher struct {
	chainServingBbdFetcher
	mu             sync.Mutex
	headerTimeouts map[time.Duration]int
	bodyTimeouts   map[time.Duration]int
}

func (s *timeoutRecordingBbdFetcher) FetchHeadersBackwards(ctx context.Context, hash common.Hash, amount uint64, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	s.mu.Lock()
	s.headerTimeouts[defaultFetcherConfig.CopyWithOptions(opts...).responseTimeout]++
	s.mu.Unlock()
	return s.chainServingBbdFetcher.FetchHeadersBackwards(ctx, hash, amount, peerId, opts...)
}

func (s *timeoutRecordingBbdFetcher) FetchBodies(ctx context.Context, headers []*types.Header, peerId *PeerId, opts ...FetcherOption) (FetcherResponse[[]*types.Body], error) {
	s.mu.Lock()
	s.bodyTimeouts[defaultFetcherConfig.CopyWithOptions(opts...).responseTimeout]++
	s.mu.Unlock()
	return s.chainServingBbdFetcher.FetchBodies(ctx, headers, peerId, opts...)
}

func TestBackwardBlockDownloader_UsesConfiguredTimeouts(t *testing.T) {
	headers := newTestHeaderChain(31, nil)
	fetcher := &timeoutRecordingBbdFetcher{
		chainServingBbdFetcher: chainServingBbdFetcher{headers: headers},
		headerTimeouts:         map[time.Duration]int{},
		bodyTimeouts:           map[time.Duration]int{},
	}
	cfg := p2pcfg.DefaultBlockDownload
	cfg.InitialHeaderFetchTimeout = 3 * time.Second
	cfg.HeaderChainBatchFetchTimeout = 4 * time.Second
	cfg.BodiesBatchFetchTimeout = 5 * time.Second

	logger := testlog.Logger(t, log.LvlCrit)
	peerTracker := NewPeerTracker(logger, nil)
	peerTracker.PeerConnected(PeerIdFromUint64(1))
	bbd := NewBackwardBlockDownloader(logger, fetcher, peerTracker, t.TempDir(), WithBlockDownloadConfig(cfg))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	feed, err := bbd.DownloadBlocksBackwards(ctx, headers[len(headers)-1].Hash(), fixedHeaderReader{headers[0]}, WithBlocksBatchSize(10))
	require.NoError(t, err)
	require.Equal(t, len(headers)-1, drainBbdFeed(ctx, t, feed))

	require.Equal(t, []time.Duration{3 * time.Second, 4 * time.Second}, slices.Sorted(maps.Keys(fetcher.headerTimeouts)))
	require.Equal(t, []time.Duration{5 * time.Second}, slices.Sorted(maps.Keys(fetcher.bodyTimeouts)))
}
