// Copyright 2024 The Erigon Authors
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
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

func TestPublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pt := newPublisherTest(t)
		pt.start()
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(1).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(2).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(3).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(4).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(5).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(6).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(7).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})
		pt.peerEvent(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(8).H512(),
			EventId: sentryproto.PeerEvent_Connect,
		})

		// we hear about block1 from peers 1,2,3,4
		header1 := &types.Header{Number: *uint256.NewInt(1)}
		block1 := types.NewBlockWithHeader(header1, nil)
		td1 := uint256.NewInt(5)
		requirePeersMayMissHash := func(peersCount int) {
			t.Helper()
			synctest.Wait()
			require.Len(t, pt.peerTracker.ListPeersMayMissBlockHash(header1.Hash()), peersCount)
		}
		requirePeersMayMissHash(8)
		pt.newBlockEvent(&DecodedInboundMessage[*eth.NewBlockPacket]{
			PeerId: PeerIdFromUint64(1),
			Decoded: &eth.NewBlockPacket{
				Block: block1,
				TD:    *td1,
			},
		})
		requirePeersMayMissHash(7)
		pt.newBlockEvent(&DecodedInboundMessage[*eth.NewBlockPacket]{
			PeerId: PeerIdFromUint64(2),
			Decoded: &eth.NewBlockPacket{
				Block: block1,
				TD:    *td1,
			},
		})
		requirePeersMayMissHash(6)
		pt.newBlockHashesEvent(&DecodedInboundMessage[*eth.NewBlockHashesPacket]{
			PeerId: PeerIdFromUint64(3),
			Decoded: &eth.NewBlockHashesPacket{
				{
					Hash:   header1.Hash(),
					Number: header1.Number.Uint64(),
				},
			},
		})
		requirePeersMayMissHash(5)
		pt.newBlockHashesEvent(&DecodedInboundMessage[*eth.NewBlockHashesPacket]{
			PeerId: PeerIdFromUint64(4),
			Decoded: &eth.NewBlockHashesPacket{
				{
					Hash:   header1.Hash(),
					Number: header1.Number.Uint64(),
				},
			},
		})
		requirePeersMayMissHash(4)

		p := pt.publisher
		p.PublishNewBlock(block1, *uint256.NewInt(55))
		// NewBlock announces should be send to only sqrt(peers) that do not know about this block hash
		// according to our knowledge: sqrt(4)=2 -> peers 5,6
		knownSends := map[PeerId]struct{}{}
		knownSends[*PeerIdFromUint64(1)] = struct{}{}
		knownSends[*PeerIdFromUint64(2)] = struct{}{}
		knownSends[*PeerIdFromUint64(3)] = struct{}{}
		knownSends[*PeerIdFromUint64(4)] = struct{}{}
		synctest.Wait()
		require.Len(t, pt.capturedSends(), 2)
		capturedSend1PeerId := *PeerIdFromH512(pt.capturedSends()[0].PeerId)
		_, known := knownSends[capturedSend1PeerId]
		require.False(t, known)
		knownSends[capturedSend1PeerId] = struct{}{}
		capturedSend2PeerId := *PeerIdFromH512(pt.capturedSends()[1].PeerId)
		_, known = knownSends[capturedSend2PeerId]
		require.False(t, known)
		knownSends[capturedSend2PeerId] = struct{}{}

		p.PublishNewBlockHashes(block1)
		// NewBlockHashes should be sent to all remaining peers that do not already know this block hash
		// according to our knowledge: peers 7,8
		synctest.Wait()
		require.Len(t, pt.capturedSends(), 4)
		capturedSend3PeerId := *PeerIdFromH512(pt.capturedSends()[2].PeerId)
		_, known = knownSends[capturedSend3PeerId]
		require.False(t, known)
		knownSends[capturedSend3PeerId] = struct{}{}
		capturedSend4PeerId := *PeerIdFromH512(pt.capturedSends()[3].PeerId)
		_, known = knownSends[capturedSend4PeerId]
		require.False(t, known)
		knownSends[capturedSend4PeerId] = struct{}{}
		require.Len(t, knownSends, 8)
		allPeerIds := slices.Collect(maps.Keys(knownSends))
		require.ElementsMatch(t, allPeerIds, []PeerId{
			*PeerIdFromUint64(1),
			*PeerIdFromUint64(2),
			*PeerIdFromUint64(3),
			*PeerIdFromUint64(4),
			*PeerIdFromUint64(5),
			*PeerIdFromUint64(6),
			*PeerIdFromUint64(7),
			*PeerIdFromUint64(8),
		})

		// all 8 peers must now know about the hash according to our knowledge
		requirePeersMayMissHash(0)
	})
}

func TestPublisher_PublishBlockRangeUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pt := newPublisherTest(t)
		pt.start()
		for i := uint64(1); i <= 3; i++ {
			pt.peerEvent(&sentryproto.PeerEvent{
				PeerId:  PeerIdFromUint64(i).H512(),
				EventId: sentryproto.PeerEvent_Connect,
			})
		}

		pt.sentryClient.EXPECT().
			HandShake(gomock.Any(), gomock.Any(), gomock.Any()).
			Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH69}, nil).
			Times(1)

		packet := eth.BlockRangeUpdatePacket{
			Earliest:   10,
			Latest:     42,
			LatestHash: common.HexToHash("0xabcdef"),
		}

		sendDone := make(chan struct{})
		pt.sentryClient.EXPECT().
			SendMessageToAll(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, outbound *sentryproto.OutboundMessageData, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				require.Equal(t, sentryproto.MessageId_BLOCK_RANGE_UPDATE_69, outbound.Id)

				var decoded eth.BlockRangeUpdatePacket
				require.NoError(t, rlp.DecodeBytes(outbound.Data, &decoded))
				require.Equal(t, packet, decoded)
				close(sendDone)
				return &sentryproto.SentPeers{}, nil
			}).
			Times(1)

		pt.publisher.PublishBlockRangeUpdate(packet)
		<-sendDone
	})
}

func newPublisherTest(t *testing.T) publisherTest {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logger := testlog.Logger(t, log.LvlCrit)
	ctrl := gomock.NewController(t)
	peerEventRegistrar := NewMockpeerEventRegistrar(ctrl)
	peerTracker := NewPeerTracker(logger, peerEventRegistrar, WithPreservingPeerShuffle)
	sentryClient := direct.NewMockSentryClient(ctrl)
	messageSender := NewMessageSender(sentryClient)
	publisher := NewPublisher(logger, messageSender, peerTracker)
	capturedSends := make([]*sentryproto.SendMessageByIdRequest, 0, 1024)
	test := publisherTest{
		ctx:                  ctx,
		ctxCancel:            cancel,
		t:                    t,
		peerTracker:          peerTracker,
		peerEventRegistrar:   peerEventRegistrar,
		publisher:            publisher,
		peerEventStream:      make(chan *sentryproto.PeerEvent),
		newBlockHashesStream: make(chan *DecodedInboundMessage[*eth.NewBlockHashesPacket]),
		newBlockStream:       make(chan *DecodedInboundMessage[*eth.NewBlockPacket]),
		sentryClient:         sentryClient,
		capturedSendsPtr:     &capturedSends,
		capturedSendsMu:      &sync.Mutex{},
	}

	test.mockPeerEvents(test.peerEventStream)
	test.mockNewBlockHashesEvents(test.newBlockHashesStream)
	test.mockNewBlockEvents(test.newBlockStream)
	test.captureSends(test.capturedSendsPtr)
	return test
}

type publisherTest struct {
	ctx                  context.Context
	ctxCancel            context.CancelFunc
	t                    *testing.T
	peerTracker          *PeerTracker
	peerEventRegistrar   *MockpeerEventRegistrar
	peerEventStream      chan *sentryproto.PeerEvent
	newBlockHashesStream chan *DecodedInboundMessage[*eth.NewBlockHashesPacket]
	newBlockStream       chan *DecodedInboundMessage[*eth.NewBlockPacket]
	sentryClient         *direct.MockSentryClient
	capturedSendsPtr     *[]*sentryproto.SendMessageByIdRequest
	capturedSendsMu      *sync.Mutex
	publisher            *Publisher
}

func (pt publisherTest) mockPeerEvents(events <-chan *sentryproto.PeerEvent) {
	pt.peerEventRegistrar.EXPECT().
		RegisterPeerEventObserver(gomock.Any(), gomock.Any()).
		DoAndReturn(func(observer event.Observer[*sentryproto.PeerEvent], opts ...RegisterOpt) UnregisterFunc {
			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				for {
					select {
					case <-ctx.Done():
						return
					case event := <-events:
						observer(event)
					}
				}
			}()

			return UnregisterFunc(cancel)
		}).
		Times(1)
}

func (pt publisherTest) peerEvent(e *sentryproto.PeerEvent) {
	sendEvent(pt.ctx, pt.t, pt.peerEventStream, e)
}

func (pt publisherTest) mockNewBlockHashesEvents(events <-chan *DecodedInboundMessage[*eth.NewBlockHashesPacket]) {
	pt.peerEventRegistrar.EXPECT().
		RegisterNewBlockHashesObserver(gomock.Any()).
		DoAndReturn(
			func(observer event.Observer[*DecodedInboundMessage[*eth.NewBlockHashesPacket]]) UnregisterFunc {
				ctx, cancel := context.WithCancel(context.Background())
				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case event := <-events:
							observer(event)
						}
					}
				}()

				return UnregisterFunc(cancel)
			},
		).
		Times(1)
}

func (pt publisherTest) newBlockHashesEvent(e *DecodedInboundMessage[*eth.NewBlockHashesPacket]) {
	sendEvent(pt.ctx, pt.t, pt.newBlockHashesStream, e)
}

func (pt publisherTest) mockNewBlockEvents(events <-chan *DecodedInboundMessage[*eth.NewBlockPacket]) {
	pt.peerEventRegistrar.EXPECT().
		RegisterNewBlockObserver(gomock.Any()).
		DoAndReturn(
			func(observer event.Observer[*DecodedInboundMessage[*eth.NewBlockPacket]]) UnregisterFunc {
				ctx, cancel := context.WithCancel(context.Background())
				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case event := <-events:
							observer(event)
						}
					}
				}()

				return UnregisterFunc(cancel)
			},
		).
		Times(1)
}

func (pt publisherTest) newBlockEvent(e *DecodedInboundMessage[*eth.NewBlockPacket]) {
	sendEvent(pt.ctx, pt.t, pt.newBlockStream, e)
}

func (pt publisherTest) captureSends(sends *[]*sentryproto.SendMessageByIdRequest) {
	pt.sentryClient.EXPECT().
		SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(
			_ context.Context,
			r *sentryproto.SendMessageByIdRequest,
			_ ...grpc.CallOption,
		) (*sentryproto.SentPeers, error) {
			pt.capturedSendsMu.Lock()
			defer pt.capturedSendsMu.Unlock()
			*sends = append(*sends, r)
			return &sentryproto.SentPeers{Peers: []*typesproto.H512{r.PeerId}}, nil
		}).
		AnyTimes()
}

// sortedCapturedSends assumes peer ids are created using PeerIdFromUint64 and sorts all captured sends by PeerId
func (pt publisherTest) capturedSends() []*sentryproto.SendMessageByIdRequest {
	pt.capturedSendsMu.Lock()
	defer pt.capturedSendsMu.Unlock()
	return *pt.capturedSendsPtr
}

func (pt publisherTest) start() {
	done := make(chan error, 1)
	go func() {
		eg, ctx := errgroup.WithContext(pt.ctx)
		eg.Go(func() error { return pt.peerTracker.Run(ctx) })
		eg.Go(func() error { return pt.publisher.Run(ctx) })
		done <- eg.Wait()
	}()
	pt.t.Cleanup(func() {
		pt.ctxCancel()
		require.ErrorIs(pt.t, <-done, context.Canceled)
	})
}

func sendEvent[T any](ctx context.Context, t *testing.T, ch chan T, e T) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	select {
	case <-ctx.Done():
		require.FailNow(t, "send timed out")
	case ch <- e: // no-op
	}
}

func TestPublisherDropsTasksOnFullQueueWithoutPanic(t *testing.T) {
	t.Parallel()

	p := NewPublisher(log.Root(), nil, nil)
	for range cap(p.tasks) {
		p.PublishBlockRangeUpdate(eth.BlockRangeUpdatePacket{Latest: 1})
	}
	require.Len(t, p.tasks, cap(p.tasks))

	// A block range update task has no block, so dropping it must not dereference one.
	require.NotPanics(t, func() {
		p.PublishBlockRangeUpdate(eth.BlockRangeUpdatePacket{Latest: 2})
	})

	// Dropping a block task still logs the block fields.
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(1)}, nil)
	require.NotPanics(t, func() {
		p.PublishNewBlock(block, *uint256.NewInt(1))
	})
	require.Len(t, p.tasks, cap(p.tasks))
}
