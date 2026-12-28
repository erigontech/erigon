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
	"bytes"
	"context"
	"errors"
	"runtime"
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
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

func TestMessageListenerIgnoresUnsolicitedBlockAccessLists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		test.sendBlockAccessLists(t, PeerIdFromUint64(1), 1, []rlp.RawValue{{0xc1}})
		synctest.Wait()
	})
}

func TestBALFetcherMatchesPeerAndRequest(t *testing.T) {
	peerId := PeerIdFromUint64(1)
	want := types.BlockAccessList{{Address: common.Address{1}}}
	raw, err := types.EncodeBlockAccessListBytes(want)
	require.NoError(t, err)
	req := BALRequest{Hash: common.Hash{1}, GasLimit: types.BalItemCost, ExpectedHash: crypto.Keccak256Hash(raw)}
	malformed := rlp.RawValue{0xc1}
	for _, tc := range []struct {
		name            string
		responsePeerId  *PeerId
		requestIdOffset uint64
		entry           rlp.RawValue
		wantErr         error
	}{
		{"matching reply", peerId, 0, raw, nil},
		{"reply from another peer", PeerIdFromUint64(2), 0, malformed, context.DeadlineExceeded},
		{"reply to another request", peerId, 1, malformed, context.DeadlineExceeded},
	} {
		runBALFetcherCase(t, tc.name, func(t *testing.T, test *messageListenerTest) {
			fetcher := test.mockBALRequest(t, peerId, req.Hash, func(requestId uint64) {
				test.sendBlockAccessLists(t, tc.responsePeerId, requestId+tc.requestIdOffset, []rlp.RawValue{tc.entry})
			})
			out, err := fetcher.fetchFromPeer(test.ctx, []BALRequest{req}, peerId, 100*time.Millisecond)
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantErr == nil {
				require.Equal(t, want, out[req.Hash].BlockAccessList())
			}
		})
	}
}

func TestBALFetcherResponse(t *testing.T) {
	malformed := rlp.RawValue{0xc2, 0x01, 0x02}
	invalid := encodeBALWithOverlappingStorageSlot(t)

	for _, tc := range []struct {
		name         string
		response     []rlp.RawValue
		expectedHash common.Hash
		missing      bool
		bad          bool
	}{
		{"malformed committed BAL", []rlp.RawValue{malformed}, crypto.Keccak256Hash(malformed), false, false},
		{"invalid committed BAL", []rlp.RawValue{invalid}, crypto.Keccak256Hash(invalid), false, false},
		{"unavailable BAL", []rlp.RawValue{{0x80}}, empty.BlockAccessListHash, true, false},
		{"commitment mismatch", []rlp.RawValue{{0xc0}}, common.Hash{1}, false, true},
		{"empty reply leaves availability unknown", nil, empty.BlockAccessListHash, false, false},
		{"uncommitted entry that is not an RLP item", []rlp.RawValue{{0xc1}}, empty.BlockAccessListHash, false, true},
		{"committed entry that is not an RLP item", []rlp.RawValue{{0xc1}}, crypto.Keccak256Hash([]byte{0xc1}), false, false},
		{"excess entry is never read", []rlp.RawValue{{0x80}, {0xc1}}, empty.BlockAccessListHash, false, true},
	} {
		runBALFetcherCase(t, tc.name, func(t *testing.T, test *messageListenerTest) {
			peerId := PeerIdFromUint64(1)
			var logs bytes.Buffer
			test.logger = log.New()
			test.logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
			req := BALRequest{Hash: common.Hash{1}, Number: 100, GasLimit: 3 * types.BalItemCost, ExpectedHash: tc.expectedHash}
			fetcher := test.mockBALRequest(t, peerId, req.Hash, func(requestId uint64) {
				test.sendBlockAccessLists(t, peerId, requestId, tc.response)
			})
			out, badPeers := fetcher.Fetch(test.ctx, []BALRequest{req}, peerId, nil, time.Second, time.Second)
			require.Empty(t, out)
			if tc.bad {
				require.Equal(t, []PeerId{*peerId}, badPeers)
				require.Contains(t, logs.String(), ErrBadBALResponse.Error())
				mockExpectPenalizePeer(t, test.sentryClient, peerId)
				fetcher.Penalize(test.ctx, badPeers)
			} else {
				require.Empty(t, badPeers)
				require.NotContains(t, logs.String(), "peer did not serve BALs")
			}
			require.Equal(t, !tc.missing, fetcher.peerTracker.PeerMayHaveBALNum(peerId, 100))
			require.Equal(t, !tc.missing, fetcher.peerTracker.PeerMayHaveBALNum(peerId, 99))
			require.True(t, fetcher.peerTracker.PeerMayHaveBALNum(peerId, 101))
		})
	}
}

func TestBALFetcherDoesNotReportUnansweredPeer(t *testing.T) {
	runBALFetcherCase(t, "timeout", func(t *testing.T, test *messageListenerTest) {
		peerId := PeerIdFromUint64(1)
		req := BALRequest{Hash: common.Hash{1}, Number: 100, GasLimit: 3 * types.BalItemCost, ExpectedHash: common.Hash{2}}
		var asked atomic.Bool
		fetcher := test.mockBALRequest(t, peerId, req.Hash, func(uint64) { asked.Store(true) })
		_, badPeers := fetcher.Fetch(test.ctx, []BALRequest{req}, peerId, nil, time.Minute, time.Second)
		require.True(t, asked.Load())
		require.Empty(t, badPeers)
	})
}

func TestBALFetcherReportsOnlyThePeerWithABadReply(t *testing.T) {
	runBALFetcherCase(t, "good primary, bad and silent fallbacks", func(t *testing.T, test *messageListenerTest) {
		req := BALRequest{Hash: common.Hash{1}, Number: 100, GasLimit: 3 * types.BalItemCost, ExpectedHash: empty.BlockAccessListHash}
		primary, bad, silent := PeerIdFromUint64(1), PeerIdFromUint64(2), PeerIdFromUint64(3)
		test.sentryClient.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, r *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				var packet eth.GetBlockAccessListsPacket66
				require.NoError(t, rlp.DecodeBytes(r.Data.Data, &packet))
				switch peerId := PeerIdFromH512(r.PeerId); {
				case peerId.Equal(primary):
					time.Sleep(time.Millisecond)
					test.sendBlockAccessLists(t, peerId, packet.RequestId, []rlp.RawValue{{0xc0}})
				case peerId.Equal(bad):
					test.sendBlockAccessLists(t, peerId, packet.RequestId, []rlp.RawValue{{0xc1, 0x01}})
				}
				return &sentryproto.SentPeers{Peers: []*typesproto.H512{r.PeerId}}, nil
			}).
			Times(3)
		fetcher := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, test.messageListener))
		start := time.Now()
		out, badPeers := fetcher.Fetch(test.ctx, []BALRequest{req}, primary, []PeerId{*bad, *silent}, time.Minute, 10*time.Second)
		require.Len(t, out, 1)
		require.Less(t, time.Since(start), 10*time.Second, "the silent peer must be cancelled, not timed out")
		require.Equal(t, []PeerId{*bad}, badPeers)
	})
}

func TestBALFetcherDoesNotAskAReportedPeerAgain(t *testing.T) {
	runBALFetcherCase(t, "valid entry and mismatch", func(t *testing.T, test *messageListenerTest) {
		reqs := []BALRequest{
			{Hash: common.Hash{1}, Number: 100, GasLimit: 3 * types.BalItemCost, ExpectedHash: empty.BlockAccessListHash},
			{Hash: common.Hash{2}, Number: 101, GasLimit: 3 * types.BalItemCost, ExpectedHash: common.Hash{0xbb}},
		}
		peerId := PeerIdFromUint64(1)
		test.sentryClient.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, r *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				var packet eth.GetBlockAccessListsPacket66
				assert.NoError(t, rlp.DecodeBytes(r.Data.Data, &packet))
				test.sendBlockAccessLists(t, peerId, packet.RequestId, []rlp.RawValue{{0xc0}, {0xc0}})
				return &sentryproto.SentPeers{Peers: []*typesproto.H512{r.PeerId}}, nil
			}).
			Times(1)
		fetcher := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, test.messageListener))
		out, badPeers := fetcher.Fetch(test.ctx, reqs, peerId, nil, time.Minute, 10*time.Second)
		require.Len(t, out, 1)
		require.Equal(t, []PeerId{*peerId}, badPeers)
	})
}

func TestBALFetcherAsksOtherPeersAfterReportingOne(t *testing.T) {
	runBALFetcherCase(t, "empty primary, bad fallback", func(t *testing.T, test *messageListenerTest) {
		reqs := []BALRequest{
			{Hash: common.Hash{1}, Number: 100, GasLimit: 3 * types.BalItemCost, ExpectedHash: empty.BlockAccessListHash},
			{Hash: common.Hash{2}, Number: 101, GasLimit: 3 * types.BalItemCost, ExpectedHash: common.Hash{0xbb}},
		}
		primary, bad := PeerIdFromUint64(1), PeerIdFromUint64(2)
		test.sentryClient.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, r *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				var packet eth.GetBlockAccessListsPacket66
				assert.NoError(t, rlp.DecodeBytes(r.Data.Data, &packet))
				peerId := PeerIdFromH512(r.PeerId)
				var reply []rlp.RawValue
				if peerId.Equal(bad) {
					reply = []rlp.RawValue{{0xc0}, {0xc0}}
				}
				test.sendBlockAccessLists(t, peerId, packet.RequestId, reply)
				return &sentryproto.SentPeers{Peers: []*typesproto.H512{r.PeerId}}, nil
			}).
			Times(3)
		fetcher := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, test.messageListener))
		out, badPeers := fetcher.Fetch(test.ctx, reqs, primary, []PeerId{*bad}, time.Minute, 10*time.Second)
		require.Len(t, out, 1)
		require.Equal(t, []PeerId{*bad}, badPeers)
	})
}

func TestBALFetcherPenalizeIsNotBlockedByStalledOrFailedKicks(t *testing.T) {
	runBALFetcherCase(t, "stalled and failed kicks", func(t *testing.T, test *messageListenerTest) {
		var stalled []PeerId
		for i := range 16 {
			stalled = append(stalled, *PeerIdFromUint64(uint64(i + 1)))
		}
		failed, other := PeerIdFromUint64(17), PeerIdFromUint64(18)
		otherKickErr := errors.New("never kicked")
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, req *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				switch peerId := PeerIdFromH512(req.PeerId); {
				case peerId.Equal(failed):
					return nil, errors.New("sentry unavailable")
				case peerId.Equal(other):
					time.Sleep(time.Millisecond)
					otherKickErr = ctx.Err()
					return &emptypb.Empty{}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			Times(len(stalled) + 2)
		ctx, cancel := context.WithTimeout(test.ctx, time.Second)
		defer cancel()
		fetcher := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, test.messageListener))
		fetcher.Penalize(ctx, append(stalled, *failed, *other))
		require.NoError(t, otherKickErr)
	})
}

func runBALFetcherCase(t *testing.T, name string, run func(*testing.T, *messageListenerTest)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			test := newMessageListenerTest(t)
			defer test.ctxCancel()
			test.mockSentryStreams()
			go test.messageListener.listenInboundMessages(test.ctx)
			run(t, test)
		})
	})
}

func (mlt *messageListenerTest) mockBALRequest(t *testing.T, peerId *PeerId, hash common.Hash, reply func(uint64)) *balFetcher {
	t.Helper()
	mlt.sentryClient.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
			require.Equal(t, sentryproto.MessageId_GET_BLOCK_ACCESS_LISTS_71, req.Data.Id)
			require.Equal(t, peerId.H512(), req.PeerId)
			var packet eth.GetBlockAccessListsPacket66
			require.NoError(t, rlp.DecodeBytes(req.Data.Data, &packet))
			require.Equal(t, eth.GetBlockAccessListsPacket{hash}, packet.GetBlockAccessListsPacket)
			reply(packet.RequestId)
			return &sentryproto.SentPeers{Peers: []*typesproto.H512{req.PeerId}}, nil
		})
	tracker := NewPeerTracker(mlt.logger, mlt.messageListener)
	tracker.PeerConnected(peerId)
	return NewBALFetcher(
		mlt.logger,
		mlt.messageListener,
		NewMessageSender(mlt.sentryClient),
		mlt.messageListener.peerPenalizer,
		tracker,
	).(*balFetcher)
}

func (mlt *messageListenerTest) sendBlockAccessLists(t *testing.T, peerId *PeerId, requestId uint64, entries []rlp.RawValue) {
	t.Helper()
	data, err := rlp.EncodeToBytes(&eth.BlockAccessListsPacket66{RequestId: requestId, BlockAccessListsPacket: entries})
	require.NoError(t, err)
	mlt.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
		message: &sentryproto.InboundMessage{Id: sentryproto.MessageId_BLOCK_ACCESS_LISTS_71, PeerId: peerId.H512(), Data: data},
	}
}

func TestDecodeEmptyBlockAccessListsResponseWithStalePooledStream(t *testing.T) {
	// sync.Pool does not always hand back the stream just returned, so repeat.
	for range 100 {
		rlp.PutStream(rlp.NewBytesStream([]byte{0x80}))
		_, err := decodeBlockAccessListsResponse(nil, 1)
		require.NoError(t, err)
	}
}

func TestDecodeBlockAccessListsResponseKeepsUnreadableTail(t *testing.T) {
	for name, tail := range map[string]rlp.RawValue{
		"truncated":          {0xc2, 0x01},
		"non-canonical size": {0xb8, 0x01, 0x05},
	} {
		t.Run(name, func(t *testing.T) {
			entries, err := decodeBlockAccessListsResponse(append([]byte{0x80}, tail...), 2)
			require.NoError(t, err)
			require.Equal(t, []rlp.RawValue{{0x80}, tail}, entries)
		})
	}
}

func TestValidateBALResponseBoundsStorageReadAllocations(t *testing.T) {
	reads := make([]uint64, 100_000)
	for i := range reads {
		reads[i] = uint64(i)
	}
	raw, err := rlp.EncodeToBytes([]any{[]any{
		common.Address{}, []any{}, reads, []any{}, []any{}, []any{},
	}})
	require.NoError(t, err)
	hash := crypto.Keccak256Hash(raw)
	reqs := []BALRequest{{Hash: common.Hash{1}, GasLimit: types.BalItemCost, ExpectedHash: hash}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out, err := validateBALResponse(reqs, []rlp.RawValue{raw})
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Empty(t, out)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestValidateBALResponseBoundsEmptySlotAllocations(t *testing.T) {
	// Duplicate slots would let the ordering check hide a missing empty slot check.
	slots := make([][]any, 100_000)
	for i := range slots {
		slots[i] = []any{uint64(i), []any{}}
	}
	raw, err := rlp.EncodeToBytes([]any{[]any{
		common.Address{}, slots, []any{}, []any{}, []any{}, []any{},
	}})
	require.NoError(t, err)
	reqs := []BALRequest{{Hash: common.Hash{1}, GasLimit: 1_000_000_000, ExpectedHash: crypto.Keccak256Hash(raw)}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out, err := validateBALResponse(reqs, []rlp.RawValue{raw})
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Empty(t, out)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestValidateBALResponseChecksHashBeforeDecoding(t *testing.T) {
	changes := make([][2]uint64, 100_000)
	for i := range changes {
		changes[i] = [2]uint64{uint64(i), 1}
	}
	raw, err := rlp.EncodeToBytes([]any{[]any{
		common.Address{}, []any{}, []any{}, changes, []any{}, []any{},
	}})
	require.NoError(t, err)
	reqs := []BALRequest{{Hash: common.Hash{1}, GasLimit: 60_000_000, ExpectedHash: common.Hash{0xff}}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out, err := validateBALResponse(reqs, []rlp.RawValue{raw})
	runtime.ReadMemStats(&after)
	require.ErrorContains(t, err, "wanted")
	require.ErrorIs(t, err, ErrBadBALResponse)
	require.Empty(t, out)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestValidateBALResponse(t *testing.T) {
	t.Parallel()
	wantBAL := types.BlockAccessList{{
		Address: common.Address{1},
	}}
	bal, err := types.EncodeBlockAccessListBytes(wantBAL)
	require.NoError(t, err)
	balHash := crypto.Keccak256Hash(bal)
	h0 := common.BytesToHash([]byte{1})
	h1 := common.BytesToHash([]byte{2})
	validGasLimit := uint64(types.BalItemCost)

	t.Run("valid populated BAL is returned", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, GasLimit: validGasLimit, ExpectedHash: balHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{bal})
		require.NoError(t, err)
		require.Equal(t, wantBAL, out[h0].BlockAccessList())
		gotRaw, err := out[h0].Bytes()
		require.NoError(t, err)
		require.Equal(t, bal, gotRaw)
	})

	t.Run("hash-matching BAL exceeding the block gas bound is discarded without a penalty", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, GasLimit: types.BalItemCost - 1, ExpectedHash: balHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{bal})
		require.NoError(t, err)
		require.NotContains(t, out, h0)
	})

	t.Run("hash-matching BAL within the Bogota allowance is returned", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, GasLimit: types.BalItemCost - 1, Bogota: true, ExpectedHash: balHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{bal})
		require.NoError(t, err)
		require.Contains(t, out, h0)
	})

	t.Run("hash-matching malformed BAL is discarded without a penalty", func(t *testing.T) {
		malformed := []byte{0xc2, 0x01, 0x02}
		reqs := []BALRequest{{Hash: h0, Number: 1, GasLimit: validGasLimit, ExpectedHash: crypto.Keccak256Hash(malformed)}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{malformed})
		require.NoError(t, err)
		require.NotContains(t, out, h0)
	})

	t.Run("0x80 sentinel is a miss not an error", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, ExpectedHash: balHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{{0x80}})
		require.NoError(t, err)
		require.NotContains(t, out, h0)
	})

	t.Run("hash-matching invalid BAL is discarded while valid entries are kept", func(t *testing.T) {
		invalid := encodeBALWithOverlappingStorageSlot(t)
		gasLimit := uint64(3 * types.BalItemCost)
		decoded, err := types.DecodeBlockAccessListSidecarForHeader(invalid, gasLimit, false)
		require.NoError(t, err)
		require.ErrorContains(t, decoded.ValidateForHeader(gasLimit, false), "in both changes and reads")
		reqs := []BALRequest{
			{Hash: h0, Number: 1, GasLimit: gasLimit, ExpectedHash: crypto.Keccak256Hash(invalid)},
			{Hash: h1, Number: 2, GasLimit: validGasLimit, ExpectedHash: balHash},
		}
		out, err := validateBALResponse(reqs, []rlp.RawValue{invalid, bal})
		require.NoError(t, err)
		require.NotContains(t, out, h0)
		require.Equal(t, wantBAL, out[h1].BlockAccessList())
	})

	t.Run("empty entry is a miss", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, ExpectedHash: balHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{{}})
		require.NoError(t, err)
		require.NotContains(t, out, h0)
	})

	t.Run("0xc0 accepted only for the empty-BAL hash", func(t *testing.T) {
		reqs := []BALRequest{{Hash: h0, Number: 1, ExpectedHash: empty.BlockAccessListHash}}
		out, err := validateBALResponse(reqs, []rlp.RawValue{{0xc0}})
		require.NoError(t, err)
		require.NotNil(t, out[h0])
		require.Empty(t, out[h0].BlockAccessList())
	})

	t.Run("0xc0 for a non-empty-BAL hash penalises but keeps valid entries", func(t *testing.T) {
		reqs := []BALRequest{
			{Hash: h0, Number: 1, ExpectedHash: empty.BlockAccessListHash},
			{Hash: h1, Number: 2, GasLimit: validGasLimit, ExpectedHash: balHash},
		}
		reqs[0].ExpectedHash = balHash
		out, err := validateBALResponse(reqs, []rlp.RawValue{{0xc0}, bal})
		require.ErrorIs(t, err, ErrBadBALResponse)
		require.NotContains(t, out, h0)
		require.Equal(t, wantBAL, out[h1].BlockAccessList())
	})

	t.Run("hash mismatch penalises but keeps valid entries", func(t *testing.T) {
		reqs := []BALRequest{
			{Hash: h0, Number: 1, ExpectedHash: common.BytesToHash([]byte{0xff})},
			{Hash: h1, Number: 2, GasLimit: validGasLimit, ExpectedHash: balHash},
		}
		out, err := validateBALResponse(reqs, []rlp.RawValue{bal, bal})
		require.ErrorIs(t, err, ErrBadBALResponse)
		require.NotContains(t, out, h0)
		require.Equal(t, wantBAL, out[h1].BlockAccessList())
	})

	t.Run("short response leaves trailing requests absent", func(t *testing.T) {
		reqs := []BALRequest{
			{Hash: h0, Number: 1, GasLimit: validGasLimit, ExpectedHash: balHash},
			{Hash: h1, Number: 2, ExpectedHash: balHash},
		}
		out, err := validateBALResponse(reqs, []rlp.RawValue{bal}) // only first answered
		require.NoError(t, err)
		require.Equal(t, wantBAL, out[h0].BlockAccessList())
		require.NotContains(t, out, h1)
	})
}

func TestBALRequestsForHeaders(t *testing.T) {
	t.Parallel()
	balHash := common.BytesToHash([]byte{0xaa})
	emptyHash := empty.BlockAccessListHash
	withBAL := &types.Header{Number: *uint256.NewInt(10), GasLimit: 30_000_000, BlockAccessListHash: &balHash}
	preFork := &types.Header{Number: *uint256.NewInt(11)}                                   // BlockAccessListHash == nil
	emptyBAL := &types.Header{Number: *uint256.NewInt(12), BlockAccessListHash: &emptyHash} // genuinely empty BAL

	reqs := balRequestsForHeaders([]*types.Header{preFork, withBAL, emptyBAL}, func(uint64) bool { return false })
	require.Len(t, reqs, 1) // pre-fork and empty-BAL headers are not requested
	require.Equal(t, withBAL.Hash(), reqs[0].Hash)
	require.Equal(t, balHash, reqs[0].ExpectedHash)
	require.Equal(t, uint64(10), reqs[0].Number)
	require.Equal(t, withBAL.GasLimit, reqs[0].GasLimit)
	require.False(t, reqs[0].Bogota)

	reqs = balRequestsForHeaders([]*types.Header{withBAL}, func(uint64) bool { return true })
	require.True(t, reqs[0].Bogota)
}

func TestFetchAcrossPeers(t *testing.T) {
	t.Parallel()
	h0 := common.BytesToHash([]byte{1})
	h1 := common.BytesToHash([]byte{2})
	reqs := []BALRequest{{Hash: h0}, {Hash: h1}}
	balA := types.NewBlockAccessListSidecar(types.BlockAccessList{{Address: common.Address{0xaa}}})
	balB := types.NewBlockAccessListSidecar(types.BlockAccessList{{Address: common.Address{0xbb}}})
	serveAll := func(rs []BALRequest) map[common.Hash]*types.BlockAccessListSidecar {
		out := map[common.Hash]*types.BlockAccessListSidecar{}
		for _, r := range rs {
			out[r.Hash] = balA
		}
		return out
	}

	t.Run("collects all BALs when one peer serves the batch", func(t *testing.T) {
		serving := PeerIdFromUint64(3)
		fetch := func(_ context.Context, rs []BALRequest, p *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			if p.Equal(serving) {
				return serveAll(rs)
			}
			return nil // non-serving peer
		}
		out := fetchAcrossPeers(context.Background(), reqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2), *serving}, 8, fetch)
		require.Len(t, out, 2)
	})

	t.Run("cancels redundant requests once the batch is complete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			serving := PeerIdFromUint64(1)
			blocked := PeerIdFromUint64(2)
			started := make(chan struct{})
			stopped := make(chan struct{})
			var queuedCalls atomic.Int32
			fetch := func(ctx context.Context, rs []BALRequest, p *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
				switch {
				case p.Equal(serving):
					<-started
					return serveAll(rs)
				case p.Equal(blocked):
					close(started)
					<-ctx.Done()
					close(stopped)
					return nil
				default:
					queuedCalls.Add(1)
					return nil
				}
			}
			result := make(chan map[common.Hash]*types.BlockAccessListSidecar, 1)
			go func() {
				result <- fetchAcrossPeers(ctx, reqs,
					[]PeerId{*serving, *blocked, *PeerIdFromUint64(3)}, 2, fetch)
			}()
			synctest.Wait()
			select {
			case got := <-result:
				require.Equal(t, serveAll(reqs), got)
			default:
				t.Fatal("complete BAL batch is still waiting for a redundant peer")
			}
			select {
			case <-stopped:
			default:
				t.Fatal("redundant peer request was not stopped")
			}
			require.Zero(t, queuedCalls.Load())
			require.NoError(t, ctx.Err())
		})
	})

	t.Run("merges partial results across peers", func(t *testing.T) {
		fetch := func(_ context.Context, _ []BALRequest, p *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			if p.Equal(PeerIdFromUint64(1)) {
				return map[common.Hash]*types.BlockAccessListSidecar{h0: balA}
			}
			return map[common.Hash]*types.BlockAccessListSidecar{h1: balB}
		}
		out := fetchAcrossPeers(context.Background(), reqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2)}, 8, fetch)
		require.Len(t, out, 2)
		require.Equal(t, balA, out[h0])
		require.Equal(t, balB, out[h1])
	})

	t.Run("no peer serves -> empty result", func(t *testing.T) {
		fetch := func(_ context.Context, _ []BALRequest, _ *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			return nil
		}
		out := fetchAcrossPeers(context.Background(), reqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2)}, 8, fetch)
		require.Empty(t, out)
	})
	t.Run("covers the whole batch when peers truncate to a response-size prefix", func(t *testing.T) {
		var hashes []common.Hash
		var prefixReqs []BALRequest
		for i := byte(1); i <= 7; i++ {
			h := common.BytesToHash([]byte{i})
			hashes = append(hashes, h)
			prefixReqs = append(prefixReqs, BALRequest{Hash: h})
		}
		fetch := func(_ context.Context, rs []BALRequest, _ *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			out := map[common.Hash]*types.BlockAccessListSidecar{}
			for _, r := range rs[:min(2, len(rs))] {
				out[r.Hash] = balA
			}
			return out
		}
		out := fetchAcrossPeers(
			context.Background(),
			prefixReqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2)},
			8,
			fetch,
		)
		require.Len(t, out, 7)
		for _, h := range hashes {
			require.Contains(t, out, h)
		}
	})
	t.Run("straggler held by a single peer is found via broadcast", func(t *testing.T) {
		var many []BALRequest
		for i := byte(1); i <= 40; i++ {
			many = append(many, BALRequest{Hash: common.BytesToHash([]byte{i})})
		}
		rare := many[37].Hash
		holder := PeerIdFromUint64(7)
		fetch := func(_ context.Context, rs []BALRequest, p *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			out := map[common.Hash]*types.BlockAccessListSidecar{}
			for _, r := range rs {
				if r.Hash == rare {
					if p.Equal(holder) {
						out[r.Hash] = balB
					}
					continue
				}
				out[r.Hash] = balA
			}
			return out
		}
		peers := make([]PeerId, 0, 13)
		for i := uint64(1); i <= 13; i++ {
			peers = append(peers, *PeerIdFromUint64(i))
		}
		out := fetchAcrossPeers(context.Background(), many, peers, 8, fetch)
		require.Len(t, out, 40)
		require.Equal(t, balB, out[rare])
	})
	t.Run("stops when no peer makes progress", func(t *testing.T) {
		var calls atomic.Int32
		fetch := func(_ context.Context, _ []BALRequest, _ *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			calls.Add(1)
			return map[common.Hash]*types.BlockAccessListSidecar{h0: balA}
		}
		out := fetchAcrossPeers(
			context.Background(),
			reqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2)},
			8,
			fetch,
		)
		require.Len(t, out, 1)
		require.LessOrEqual(t, calls.Load(), int32(4))
	})
	t.Run("honours the parallelism limit", func(t *testing.T) {
		var live, peak atomic.Int32
		fetch := func(_ context.Context, _ []BALRequest, _ *PeerId) map[common.Hash]*types.BlockAccessListSidecar {
			n := live.Add(1)
			for {
				if p := peak.Load(); n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			live.Add(-1)
			return nil // none serve, so every peer is tried
		}
		fetchAcrossPeers(context.Background(), reqs,
			[]PeerId{*PeerIdFromUint64(1), *PeerIdFromUint64(2), *PeerIdFromUint64(3), *PeerIdFromUint64(4)}, 2, fetch)
		require.LessOrEqual(t, peak.Load(), int32(2)) // limit 2 enforced (would reach 4 unbounded)
	})
}

func encodeBALWithOverlappingStorageSlot(t *testing.T) rlp.RawValue {
	t.Helper()
	raw, err := types.EncodeBlockAccessListBytes(types.BlockAccessList{{
		Address: common.Address{1},
		StorageChanges: []types.SlotChanges{{
			Slot:    accounts.InternKey(common.Hash{1}),
			Changes: []*types.StorageChange{{Index: 0, Value: *uint256.NewInt(1)}},
		}},
		StorageReads: []common.Hash{{1}},
	}})
	require.NoError(t, err)
	return raw
}
