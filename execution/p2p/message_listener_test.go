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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/generics"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

func expectPeerStream(t *testing.T, client *direct.MockSentryClient) *libsentry.SentryStreamS[*sentryproto.PeerEvent] {
	t.Helper()
	server, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](t.Context())
	client.EXPECT().PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *sentryproto.PeerEventsRequest, _ ...grpc.CallOption) (sentryproto.Sentry_PeerEventsClient, error) {
			stream.Ctx = ctx
			return stream, nil
		})
	return server
}

func TestPeerTrackerFailedReconnect(t *testing.T) {
	for _, failure := range []string{"SetStatus", "PeerEvents", "Recv", "Malformed"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newMessageListenerTest(t)
				defer test.ctxCancel()
				client := test.sentryClient
				test.messageListener.sentryClient = libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{client})
				client.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil)
				first := expectPeerStream(t, client)
				unavailable := status.Error(codes.Unavailable, "offline")
				switch failure {
				case "SetStatus":
					client.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil)
					client.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, unavailable)
				case "Recv":
					expectPeerStream(t, client).Err(unavailable)
				case "PeerEvents":
					client.EXPECT().PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, unavailable)
				}
				client.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil).AnyTimes()
				replacement := expectPeerStream(t, client)
				tracker := NewPeerTracker(test.logger, test.messageListener)
				startTracker(t, tracker)
				peer := PeerIdFromUint64(1)
				require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: peer.H512()}))
				synctest.Wait()
				require.Equal(t, []*PeerId{peer}, tracker.ListPeers())
				first.Err(unavailable)
				synctest.Wait()
				time.Sleep(3500 * time.Millisecond)
				synctest.Wait()
				assert.Equal(t, []*PeerId{peer}, tracker.ListPeers())
				time.Sleep(2 * time.Second)
				synctest.Wait()
				assert.Equal(t, []*PeerId{peer}, tracker.ListPeers())
				if failure == "Malformed" {
					id := peer.H512()
					id.Lo.Hi = nil
					require.NoError(t, replacement.Send(&sentryproto.PeerEvent{PeerId: id}))
					synctest.Wait()
				}
				time.Sleep(4499 * time.Millisecond)
				synctest.Wait()
				assert.Equal(t, []*PeerId{peer}, tracker.ListPeers())
				time.Sleep(time.Millisecond)
				synctest.Wait()
				require.Empty(t, tracker.ListPeers(), "a silent stream cannot extend the grace period")
			})
		})
	}
}

func TestPeerTrackerReplayKeepsPeerVisible(t *testing.T) {
	test := newMessageListenerTest(t)
	defer test.ctxCancel()
	first := expectPeerStream(t, test.sentryClient)
	peer := PeerIdFromUint64(1)
	connect := &sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: peer.H512()}
	lost := errors.New("stream lost")
	finished := make(chan struct{})
	// Even a burst of replacements should leave only the current expiry waiter.
	before := runtime.NumGoroutine()
	remaining := 2000
	test.sentryClient.EXPECT().PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *sentryproto.PeerEventsRequest, _ ...grpc.CallOption) (sentryproto.Sentry_PeerEventsClient, error) {
			server, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](ctx)
			if remaining == 0 {
				close(finished)
				return stream, nil
			}
			remaining--
			if err := server.Send(connect); err != nil {
				return nil, err
			}
			server.Err(lost)
			return stream, nil
		}).AnyTimes()
	test.mockSentryStreams()
	tracker := NewPeerTracker(test.logger, test.messageListener)
	startTracker(t, tracker)

	require.NoError(t, first.Send(connect))
	require.Eventually(t, func() bool { return len(tracker.ListPeers()) == 1 }, 5*time.Second, time.Millisecond)
	first.Err(lost)
	timeout := time.After(10 * time.Second)
	for {
		select {
		case <-finished:
			require.Equal(t, []*PeerId{peer}, tracker.ListPeers())
			require.Eventually(t, func() bool { return runtime.NumGoroutine()-before < 100 }, time.Second, time.Millisecond, "replaced waiters were not released")
			return
		case <-timeout:
			t.Fatal("peer replay did not finish")
		default:
			if len(tracker.ListPeers()) == 0 {
				t.Fatal("peer disappeared between withdrawal and replay")
			}
		}
	}
}

func TestPeerTrackerColdStartWithOfflineSentry(t *testing.T) {
	for name, offlineLast := range map[string]bool{"offline first": false, "offline last": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newMessageListenerTest(t)
				defer test.ctxCancel()
				offline := direct.NewMockSentryClient(gomock.NewController(t))
				offline.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *emptypb.Empty, _ ...grpc.CallOption) (*sentryproto.HandShakeReply, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					}).Times(2)
				client := test.sentryClient
				client.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil).AnyTimes()
				client.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil).AnyTimes()
				events := expectPeerStream(t, client)
				replies, stream := libsentry.NewSentryStream[*sentryproto.InboundMessage](test.ctx)
				client.EXPECT().Messages(gomock.Any(), gomock.Any(), gomock.Any()).Return(stream, nil)

				listener := test.messageListener
				sources := []sentryproto.SentryClient{offline, client}
				if offlineLast {
					sources[0], sources[1] = sources[1], sources[0]
				}
				listener.sentryClient = libsentry.NewSentryMultiplexer(sources)
				listener.peerPenalizer = NewPeerPenalizer(listener.sentryClient)
				offline.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					})
				badPeer := PeerIdFromUint64(2)
				// Hold the healthy kick open through the burst so all ten calls overlap.
				release := make(chan struct{})
				defer close(release)
				client.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, r *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
						assert.Equal(t, badPeer, PeerIdFromH512(r.PeerId))
						<-release
						return &emptypb.Empty{}, nil
					})
				tracker := NewPeerTracker(test.logger, listener)
				received := make(chan uint64, 1)
				defer listener.RegisterBlockHeadersObserver(func(msg *DecodedInboundMessage[*eth.BlockHeadersPacket66]) {
					received <- msg.Decoded.RequestId
				})()
				test.start()
				startTracker(t, tracker)
				peer := PeerIdFromUint64(1)
				require.NoError(t, events.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: peer.H512()}))
				synctest.Wait()
				require.Equal(t, []*PeerId{peer}, tracker.ListPeersMayHaveBlockNum(100))
				sendReply := func(id uint64) {
					t.Helper()
					require.NoError(t, replies.Send(&sentryproto.InboundMessage{
						Id: sentryproto.MessageId_BLOCK_HEADERS_66, PeerId: peer.H512(),
						Data: newMockBlockHeadersPacket66Bytes(t, id, 1),
					}))
				}
				sendReply(7)
				synctest.Wait()
				require.Len(t, received, 1, "an offline sentry must not block replies from the connected peer")
				require.Equal(t, uint64(7), <-received)

				for range 10 {
					require.NoError(t, replies.Send(&sentryproto.InboundMessage{
						Id: sentryproto.MessageId_BLOCK_HEADERS_66, PeerId: badPeer.H512(), Data: []byte{0xc1},
					}))
				}
				sendReply(8)
				synctest.Wait()
				require.Len(t, received, 1, "healthy reply must arrive before the first penalty times out")
				require.Equal(t, uint64(8), <-received)
			})
		})
	}
}

func TestPeerTrackerKeepsHealthySentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		offline := direct.NewMockSentryClient(gomock.NewController(t))
		clients := []sentryproto.SentryClient{offline, test.sentryClient}
		test.messageListener.sentryClient = libsentry.NewSentryMultiplexer(clients)
		first := expectPeerStream(t, offline)
		other := expectPeerStream(t, test.sentryClient)
		for _, c := range []*direct.MockSentryClient{offline, test.sentryClient} {
			c.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil).AnyTimes()
		}
		offline.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil)
		offline.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "offline")).MinTimes(1)
		test.sentryClient.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil).AnyTimes()
		pt := NewPeerTracker(test.logger, test.messageListener)
		startTracker(t, pt)
		gone, shared, keep := PeerIdFromUint64(1), PeerIdFromUint64(2), PeerIdFromUint64(3)
		connect := func(id *PeerId) *sentryproto.PeerEvent {
			return &sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: id.H512()}
		}
		require.NoError(t, first.Send(connect(gone)))
		require.NoError(t, first.Send(connect(gone)))
		require.NoError(t, first.Send(connect(shared)))
		require.NoError(t, other.Send(connect(shared)))
		require.NoError(t, other.Send(connect(keep)))
		synctest.Wait()
		require.Len(t, pt.ListPeers(), 3)
		pt.BlockNumMissing(keep, 100)
		require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: keep.H512()}))
		require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: shared.H512()}))
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{gone, shared, keep}, pt.ListPeers())
		require.NoError(t, first.Send(connect(shared)))
		synctest.Wait()
		require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: gone.H512()}))
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{shared, keep}, pt.ListPeers())
		// The first source cannot reconnect. A disconnect on the healthy
		// source must not leave the shared peer selectable indefinitely.
		require.NoError(t, first.Send(connect(gone)))
		synctest.Wait()
		first.Close()
		synctest.Wait()
		time.Sleep(10*time.Second - time.Millisecond)
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{gone, shared, keep}, pt.ListPeers())
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{shared, keep}, pt.ListPeers())
		require.Equal(t, []*PeerId{shared}, pt.ListPeersMayHaveBlockNum(100))
		require.NoError(t, other.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: shared.H512()}))
		synctest.Wait()
		require.Equal(t, []*PeerId{keep}, pt.ListPeers())
		require.NoError(t, other.Send(connect(shared)))
		require.NoError(t, other.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: keep.H512()}))
		require.NoError(t, other.Send(connect(keep)))
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{shared, keep}, pt.ListPeersMayHaveBlockNum(100))
	})
}

func TestPeerTrackerWaitsForStreamShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		_, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](test.ctx)
		test.sentryClient.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil)
		test.sentryClient.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil)
		test.sentryClient.EXPECT().PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).Return(stream, nil)
		finish := make(chan struct{})
		test.sentryClient.EXPECT().MarkDisconnected().Do(func() { <-finish })
		pt := NewPeerTracker(test.logger, test.messageListener)
		done := make(chan error, 1)
		go func() { done <- pt.Run(test.ctx) }()
		synctest.Wait()
		test.ctxCancel()
		synctest.Wait()
		assert.Empty(t, done, "Run returned while a stream was still unwinding")
		close(finish)
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestPeerTrackerUnavailableReplay(t *testing.T) {
	testPeerTrackerStreamReplay(t, func(first *libsentry.SentryStreamS[*sentryproto.PeerEvent]) {
		first.Err(status.Error(codes.Unavailable, "reconnect"))
		synctest.Wait()
		time.Sleep(2900 * time.Millisecond)
	}, true)
}

func TestPeerTrackerStreamOverflowReplay(t *testing.T) {
	testPeerTrackerStreamReplay(t, func(first *libsentry.SentryStreamS[*sentryproto.PeerEvent]) {
		first.Err(status.Error(codes.ResourceExhausted, "peer event queue overflow"))
	}, false)
}

func TestPeerTrackerStreamObserverPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		first := expectPeerStream(t, test.sentryClient)
		second := expectPeerStream(t, test.sentryClient)
		test.mockSentryStreams()
		calls := 0
		var unregister UnregisterFunc
		unregister = test.messageListener.RegisterPeerEventObserver(func(*sentryproto.PeerEvent) {
			calls++
			if calls == 1 {
				panic("observer failed")
			}
			unregister()
			calls++
		}, WithReplayConnected(test.ctx, func(map[PeerId]int) {}))
		synctest.Wait()
		for _, stream := range []*libsentry.SentryStreamS[*sentryproto.PeerEvent]{first, second} {
			require.NoError(t, stream.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: PeerIdFromUint64(1).H512()}))
			synctest.Wait()
		}
		require.Equal(t, 3, calls, "replacement callback must be able to unregister itself")
		sendConnections(t, second, PeerIdFromUint64(2))
		synctest.Wait()
		require.Equal(t, 3, calls, "no callbacks after unregister")
	})
}

func testPeerTrackerStreamReplay(t *testing.T, end func(*libsentry.SentryStreamS[*sentryproto.PeerEvent]), checkDelay bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		first := expectPeerStream(t, test.sentryClient)
		second := expectPeerStream(t, test.sentryClient)
		test.mockSentryStreams()
		tracker := NewPeerTracker(test.logger, test.messageListener)
		startTracker(t, tracker)
		keep, gone := PeerIdFromUint64(1), PeerIdFromUint64(2)
		for _, peer := range []*PeerId{keep, gone} {
			require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: peer.H512()}))
		}
		synctest.Wait()
		require.Len(t, tracker.ListPeers(), 2)
		tracker.BlockNumMissing(keep, 100)
		end(first)
		synctest.Wait()
		if checkDelay {
			require.ElementsMatch(t, []*PeerId{keep, gone}, tracker.ListPeers())
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{keep, gone}, tracker.ListPeers())
		require.NoError(t, second.Send(&sentryproto.PeerEvent{EventId: 99, PeerId: keep.H512()}))
		synctest.Wait()
		require.ElementsMatch(t, []*PeerId{keep, gone}, tracker.ListPeers())
		require.NoError(t, second.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: keep.H512()}))
		synctest.Wait()
		time.Sleep(11 * time.Second) // An old expiry must not clear the new stream.
		synctest.Wait()
		require.Equal(t, []*PeerId{keep}, tracker.ListPeers())
		require.Empty(t, tracker.ListPeersMayHaveBlockNum(100))
	})
}

func TestMessageListenerRegisterBlockHeadersObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		var done atomic.Bool
		observer := func(message *DecodedInboundMessage[*eth.BlockHeadersPacket66]) {
			require.Equal(t, peerId, message.PeerId)
			require.Equal(t, uint64(1), message.Decoded.RequestId)
			require.Len(t, message.Decoded.BlockHeadersPacket, 2)
			require.Equal(t, uint64(1), message.Decoded.BlockHeadersPacket[0].Number.Uint64())
			require.Equal(t, uint64(2), message.Decoded.BlockHeadersPacket[1].Number.Uint64())
			done.Store(true)
		}

		unregister := test.messageListener.RegisterBlockHeadersObserver(observer)
		t.Cleanup(unregister)

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				Data:   newMockBlockHeadersPacket66Bytes(t, 1, 2),
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func TestMessageListenerRegisterPeerEventObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		var done atomic.Bool
		observer := func(message *sentryproto.PeerEvent) {
			require.Equal(t, peerId.H512(), message.PeerId)
			require.Equal(t, sentryproto.PeerEvent_Connect, message.EventId)
			done.Store(true)
		}

		unregister := test.messageListener.RegisterPeerEventObserver(observer)
		t.Cleanup(unregister)

		test.peerEventsStream <- &delayedMessage[*sentryproto.PeerEvent]{
			message: &sentryproto.PeerEvent{
				PeerId:  peerId.H512(),
				EventId: sentryproto.PeerEvent_Connect,
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func TestMessageListenerRegisterNewBlockObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		var done atomic.Bool
		observer := func(message *DecodedInboundMessage[*eth.NewBlockPacket]) {
			require.Equal(t, peerId, message.PeerId)
			require.Equal(t, uint64(1), message.Decoded.Block.NumberU64())
			done.Store(true)
		}

		unregister := test.messageListener.RegisterNewBlockObserver(observer)
		t.Cleanup(unregister)

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_NEW_BLOCK_66,
				PeerId: peerId.H512(),
				Data:   newMockNewBlockPacketBytes(t),
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func TestMessageListenerRegisterNewBlockHashesObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		var done atomic.Bool
		observer := func(message *DecodedInboundMessage[*eth.NewBlockHashesPacket]) {
			require.Equal(t, peerId, message.PeerId)
			require.Len(t, *message.Decoded, 1)
			require.Equal(t, uint64(1), (*message.Decoded)[0].Number)
			done.Store(true)
		}

		unregister := test.messageListener.RegisterNewBlockHashesObserver(observer)
		t.Cleanup(unregister)

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_NEW_BLOCK_HASHES_66,
				PeerId: peerId.H512(),
				Data:   newMockNewBlockHashesPacketBytes(t),
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func TestMessageListenerRegisterBlockBodiesObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		header := newMockBlockHeaders(1)[0]
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		test.start()
		var done atomic.Bool
		observer := func(message *DecodedInboundMessage[BlockBodiesEnvelope]) {
			require.Equal(t, peerId, message.PeerId)
			require.Equal(t, uint64(23), message.Decoded.RequestId)
			bodies, err := decodeBlockBodiesResponse(message.Decoded.EncodedBodies, []*types.Header{header})
			require.NoError(t, err)
			require.Len(t, bodies, 1)
			done.Store(true)
		}

		unregister := test.messageListener.RegisterBlockBodiesObserver(observer)
		t.Cleanup(unregister)

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_BLOCK_BODIES_66,
				PeerId: peerId.H512(),
				Data:   newMockBlockBodiesPacketBytes(t, 23, &types.Body{}),
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func TestMessageListenerPenalizesMalformedListEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   sentryproto.MessageId
		data []byte
	}{
		{"truncated BAL length", sentryproto.MessageId_BLOCK_ACCESS_LISTS_71, []byte{rlp.LongListCode + 1}},
		{"truncated block bodies length", sentryproto.MessageId_BLOCK_BODIES_66, []byte{rlp.LongListCode + 1}},
		{"payload extends past envelope", sentryproto.MessageId_BLOCK_ACCESS_LISTS_71, []byte{0xc2, 1, 0xc1, 0x80}},
		{"extra field after payload", sentryproto.MessageId_BLOCK_ACCESS_LISTS_71, []byte{0xc3, 1, 0xc0, 0x80}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newMessageListenerTest(t)
				defer test.ctxCancel()
				peerId := PeerIdFromUint64(1)
				mockExpectPenalizePeer(t, test.sentryClient, peerId)
				err := test.messageListener.notifyListResponse(t.Context(), &sentryproto.InboundMessage{
					Id:     tc.id,
					PeerId: peerId.H512(),
					Data:   tc.data,
				})
				require.True(t, rlp.IsInvalidRLPError(err))
				synctest.Wait()
			})
		})
	}
}

func TestMessageListenerShouldPenalizePeerWhenErrInvalidRlp(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		peerId1 := PeerIdFromUint64(1)
		peerId2 := PeerIdFromUint64(2)
		test := newMessageListenerTest(t)
		test.mockSentryStreams()
		mockExpectPenalizePeer(t, test.sentryClient, peerId1)
		test.start()
		var done atomic.Bool
		observer := func(message *DecodedInboundMessage[*eth.BlockHeadersPacket66]) {
			require.Equal(t, peerId2, message.PeerId)
			done.Store(true)
		}

		unregister := test.messageListener.RegisterBlockHeadersObserver(observer)
		t.Cleanup(unregister)

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId1.H512(),
				Data:   []byte{'i', 'n', 'v', 'a', 'l', 'i', 'd', '.', 'r', 'l', 'p'},
			},
		}

		test.inboundMessagesStream <- &delayedMessage[*sentryproto.InboundMessage]{
			message: &sentryproto.InboundMessage{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId2.H512(),
				Data:   newMockBlockHeadersPacket66Bytes(t, 1, 1),
			},
		}

		synctest.Wait()
		require.True(t, done.Load())
	})
}

func newMessageListenerTest(t *testing.T) *messageListenerTest {
	ctx, cancel := context.WithCancel(context.Background())
	logger := testlog.Logger(t, log.LvlCrit)
	ctrl := gomock.NewController(t)
	inboundMessagesStream := make(chan *delayedMessage[*sentryproto.InboundMessage])
	peerEventsStream := make(chan *delayedMessage[*sentryproto.PeerEvent])
	sentryClient := direct.NewMockSentryClient(ctrl)
	statusDataFactory := libsentry.StatusDataFactory(func(ctx context.Context) (*sentryproto.StatusData, error) {
		return &sentryproto.StatusData{}, nil
	})
	peerPenalizer := NewPeerPenalizer(sentryClient)
	return &messageListenerTest{
		ctx:                   ctx,
		ctxCancel:             cancel,
		t:                     t,
		logger:                logger,
		sentryClient:          sentryClient,
		messageListener:       NewMessageListener(logger, sentryClient, statusDataFactory, peerPenalizer),
		inboundMessagesStream: inboundMessagesStream,
		peerEventsStream:      peerEventsStream,
	}
}

type messageListenerTest struct {
	ctx                   context.Context
	ctxCancel             context.CancelFunc
	t                     *testing.T
	logger                log.Logger
	sentryClient          *direct.MockSentryClient
	messageListener       *MessageListener
	inboundMessagesStream chan *delayedMessage[*sentryproto.InboundMessage]
	peerEventsStream      chan *delayedMessage[*sentryproto.PeerEvent]
}

// start runs the message listener until the end of a synctest bubble.
func (mlt *messageListenerTest) start() {
	done := make(chan error, 1)
	go func() { done <- mlt.messageListener.Run(mlt.ctx) }()
	mlt.t.Cleanup(func() {
		mlt.ctxCancel()
		require.ErrorIs(mlt.t, <-done, context.Canceled)
	})
}

func (mlt *messageListenerTest) mockSentryStreams() {
	mlt.sentryClient.
		EXPECT().
		HandShake(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, nil).
		AnyTimes()
	mlt.sentryClient.
		EXPECT().
		SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, nil).
		AnyTimes()
	mlt.sentryClient.
		EXPECT().
		MarkDisconnected().
		AnyTimes()
	mlt.sentryClient.
		EXPECT().
		Messages(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&mockSentryMessagesStream[*sentryproto.InboundMessage]{
			ctx:    mlt.ctx,
			stream: mlt.inboundMessagesStream,
		}, nil).
		AnyTimes()
	mlt.sentryClient.
		EXPECT().
		PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&mockSentryMessagesStream[*sentryproto.PeerEvent]{
			ctx:    mlt.ctx,
			stream: mlt.peerEventsStream,
		}, nil).
		AnyTimes()
}

type delayedMessage[M any] struct {
	message       M
	responseDelay time.Duration
}

type mockSentryMessagesStream[M any] struct {
	ctx    context.Context
	stream <-chan *delayedMessage[M]
}

func (s *mockSentryMessagesStream[M]) Recv() (M, error) {
	return generics.Zero[M](), nil
}

func (s *mockSentryMessagesStream[M]) Header() (metadata.MD, error) {
	return nil, nil
}

func (s *mockSentryMessagesStream[M]) Trailer() metadata.MD {
	return nil
}

func (s *mockSentryMessagesStream[M]) CloseSend() error {
	return nil
}

func (s *mockSentryMessagesStream[M]) Context() context.Context {
	return s.ctx
}

func (s *mockSentryMessagesStream[M]) SendMsg(_ any) error {
	return nil
}

func (s *mockSentryMessagesStream[M]) RecvMsg(msg any) error {
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case mockMsg := <-s.stream:
		if mockMsg.responseDelay > time.Duration(0) {
			time.Sleep(mockMsg.responseDelay)
		}

		switch any(mockMsg.message).(type) {
		case *sentryproto.InboundMessage:
			msg, ok := msg.(*sentryproto.InboundMessage)
			if !ok {
				return errors.New("unexpected msg type")
			}

			mockMsg := any(mockMsg.message).(*sentryproto.InboundMessage)
			msg.Id = mockMsg.Id
			msg.Data = mockMsg.Data
			msg.PeerId = mockMsg.PeerId
		case *sentryproto.PeerEvent:
			msg, ok := msg.(*sentryproto.PeerEvent)
			if !ok {
				return errors.New("unexpected msg type")
			}

			mockMsg := any(mockMsg.message).(*sentryproto.PeerEvent)
			msg.PeerId = mockMsg.PeerId
			msg.EventId = mockMsg.EventId
		default:
			return errors.New("unsupported type")
		}

		return nil
	}
}

func newMockBlockHeadersPacket66Bytes(t *testing.T, requestId uint64, numHeaders int) []byte {
	headers := newMockBlockHeaders(numHeaders)
	return blockHeadersPacket66Bytes(t, requestId, headers)
}

func newMockBlockHeaders(numHeaders int) []*types.Header {
	headers := make([]*types.Header, numHeaders)
	var parentHeader *types.Header
	for i := range headers {
		var parentHash common.Hash
		if parentHeader != nil {
			parentHash = parentHeader.Hash()
		}

		headers[i] = newMockHeaderForBody(uint64(i)+1, &types.Body{})
		headers[i].ParentHash = parentHash

		parentHeader = headers[i]
	}

	return headers
}

func newMockHeaderForBody(number uint64, body *types.Body) *types.Header {
	header := &types.Header{Number: *uint256.NewInt(number)}
	return types.NewBlock(header, body.Transactions, body.Uncles, nil, body.Withdrawals, nil).HeaderNoCopy()
}

func blockHeadersPacket66Bytes(t *testing.T, requestId uint64, headers []*types.Header) []byte {
	blockHeadersPacket66 := eth.BlockHeadersPacket66{
		RequestId:          requestId,
		BlockHeadersPacket: headers,
	}
	blockHeadersPacket66Bytes, err := rlp.EncodeToBytes(&blockHeadersPacket66)
	require.NoError(t, err)
	return blockHeadersPacket66Bytes
}

func newMockNewBlockPacketBytes(t *testing.T) []byte {
	newBlockPacket := eth.NewBlockPacket{
		Block: types.NewBlock(newMockBlockHeaders(1)[0], nil, nil, nil, nil, nil),
	}
	newBlockPacketBytes, err := rlp.EncodeToBytes(&newBlockPacket)
	require.NoError(t, err)
	return newBlockPacketBytes
}

func newMockNewBlockHashesPacketBytes(t *testing.T) []byte {
	newBlockHashesPacket := eth.NewBlockHashesPacket{
		{
			Number: 1,
		},
	}
	newBlockHashesPacketBytes, err := rlp.EncodeToBytes(&newBlockHashesPacket)
	require.NoError(t, err)
	return newBlockHashesPacketBytes
}

func newMockBlockBodiesPacketBytes(t *testing.T, requestId uint64, bodies ...*types.Body) []byte {
	newBlockHashesPacket := eth.BlockBodiesPacket66{
		RequestId:         requestId,
		BlockBodiesPacket: bodies,
	}
	newBlockHashesPacketBytes, err := rlp.EncodeToBytes(&newBlockHashesPacket)
	require.NoError(t, err)
	return newBlockHashesPacketBytes
}

func newMockRawBlockBodiesPacketBytes(t *testing.T, requestId uint64, bodies ...rlp.RawValue) []byte {
	packet := eth.BlockBodiesRLPPacket66{
		RequestId:            requestId,
		BlockBodiesRLPPacket: bodies,
	}
	packetBytes, err := rlp.EncodeToBytes(&packet)
	require.NoError(t, err)
	return packetBytes
}

func mockExpectPenalizePeer(t *testing.T, sentryClient *direct.MockSentryClient, peerId *PeerId) {
	sentryClient.EXPECT().
		PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
			assert.Equal(t, peerId, PeerIdFromH512(req.PeerId))
			return &emptypb.Empty{}, nil
		}).
		Times(1)
}

func TestPenaltyDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		release := make(chan struct{})
		defer close(release)
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				<-release // The in-process server may ignore cancellation.
				return &emptypb.Empty{}, nil
			})
		result := make(chan error, 1)
		go func() {
			err := &ErrTooManyHeaders{}
			f := NewPenalizingFetcher(test.logger, nil, test.messageListener.peerPenalizer)
			result <- f.maybePenalize(test.ctx, PeerIdFromUint64(1), err, err)
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case err := <-result:
			require.NotErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "penalty failed")
			var invalid *ErrTooManyHeaders
			require.ErrorAs(t, err, &invalid)
		default:
			t.Fatal("fetcher is still waiting for the direct sentry")
		}
	})
}

func TestPenaltyFailureDoesNotCancelSibling(t *testing.T) {
	for _, directMux := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			first, second := direct.NewMockSentryClient(gomock.NewController(t)), direct.NewMockSentryClient(gomock.NewController(t))
			offline, refused := errors.New("offline"), errors.New("kick refused")
			first.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, offline)
			second.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
					time.Sleep(5 * time.Millisecond)
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					return nil, refused
				})
			mux := libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{first, second})
			var err error
			if directMux {
				_, err = mux.PenalizePeer(t.Context(), &sentryproto.PenalizePeerRequest{PeerId: PeerIdFromUint64(1).H512(), Penalty: sentryproto.PenaltyKind_Kick})
			} else {
				err = NewPeerPenalizer(mux).Penalize(t.Context(), PeerIdFromUint64(1))
			}
			require.ErrorIs(t, err, offline)
			require.ErrorIs(t, err, refused)
		})
	}
}

func TestReplayObserverSources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		a, b, stalled := test.sentryClient, direct.NewMockSentryClient(gomock.NewController(t)), direct.NewMockSentryClient(gomock.NewController(t))
		stalled.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *emptypb.Empty, _ ...grpc.CallOption) (*sentryproto.HandShakeReply, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
		for _, c := range []*direct.MockSentryClient{a, b} {
			c.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil).AnyTimes()
			c.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil).AnyTimes()
		}
		first, next, other := expectPeerStream(t, a), expectPeerStream(t, a), expectPeerStream(t, b)
		test.messageListener.sentryClient = libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{a, b, stalled})
		peers := make(map[PeerId]bool)
		defer test.messageListener.RegisterPeerEventObserver(func(e *sentryproto.PeerEvent) {
			id := *PeerIdFromH512(e.PeerId)
			if e.EventId == sentryproto.PeerEvent_Connect {
				peers[id] = true
			} else {
				delete(peers, id)
			}
		}, WithReplayConnected(test.ctx, func(remaining map[PeerId]int) {
			for id := range peers {
				if remaining[id] == 0 {
					delete(peers, id)
				}
			}
		}))()
		shared, gone, fresh := PeerIdFromUint64(1), PeerIdFromUint64(2), PeerIdFromUint64(3)
		sendConnections(t, first, shared, gone)
		sendConnections(t, other, shared)
		synctest.Wait()
		require.Len(t, peers, 2)
		require.NoError(t, first.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: shared.H512()}))
		synctest.Wait()
		require.True(t, peers[*shared])
		first.Close()
		time.Sleep(5 * time.Second)
		sendConnections(t, next, fresh)
		synctest.Wait()
		require.Equal(t, map[PeerId]bool{*shared: true, *fresh: true}, peers)
	})
}

func sendConnections(t *testing.T, stream *libsentry.SentryStreamS[*sentryproto.PeerEvent], ids ...*PeerId) {
	t.Helper()
	for _, id := range ids {
		require.NoError(t, stream.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: id.H512()}))
	}
}

func TestPenaltyBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		p := test.messageListener.peerPenalizer
		release := make(chan struct{})
		defer close(release)
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				<-release
				return &emptypb.Empty{}, nil
			}).Times(maxPendingPenalties)
		for i := range maxPendingPenalties {
			p.penalizeAsync(test.ctx, PeerIdFromUint64(uint64(i)), test.logger)
		}
		synctest.Wait()
		// Waiting for a slot must respect the caller's shorter deadline.
		ctx, cancel := context.WithTimeout(test.ctx, 50*time.Millisecond)
		defer cancel()
		started := time.Now()
		require.ErrorIs(t, p.Penalize(ctx, PeerIdFromUint64(0)), context.DeadlineExceeded)
		require.Equal(t, 50*time.Millisecond, time.Since(started))
		time.Sleep(time.Second)
		synctest.Wait()
		// A timed-out call still owns its slot until the local sentry actually returns.
		require.ErrorIs(t, p.Penalize(test.ctx, PeerIdFromUint64(maxPendingPenalties)), context.DeadlineExceeded)
	})
}

func TestPenaltyCallsHaveIndependentCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		p := test.messageListener.peerPenalizer
		peer := PeerIdFromUint64(1)
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				select {
				case <-time.After(20 * time.Millisecond):
					return &emptypb.Empty{}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}).Times(2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- p.Penalize(ctx, peer) }()
		synctest.Wait()
		go func() { second <- p.Penalize(t.Context(), peer) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		require.NoError(t, <-second)
	})
}

func TestBALPenalizesAllRespondingPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		const total = 100
		kicked := make(chan PeerId, total)
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, r *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				time.Sleep(20 * time.Millisecond)
				kicked <- *PeerIdFromH512(r.PeerId)
				return &emptypb.Empty{}, nil
			}).Times(total)
		f := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), test.messageListener.peerPenalizer, NewPeerTracker(test.logger, nil))
		peers := make([]PeerId, total)
		for i := range peers {
			peers[i] = *PeerIdFromUint64(uint64(i + 1))
		}
		f.Penalize(t.Context(), peers)
		require.Len(t, kicked, total)
		got := make([]PeerId, total)
		for i := range got {
			got[i] = <-kicked
		}
		require.ElementsMatch(t, peers, got)
	})
}

type excessHeadersFetcher struct{ Fetcher }

func (excessHeadersFetcher) FetchHeaders(context.Context, uint64, uint64, *PeerId, ...FetcherOption) (FetcherResponse[[]*types.Header], error) {
	return FetcherResponse[[]*types.Header]{}, &ErrTooManyHeaders{requested: 2, received: 3}
}

func TestPenaltyTimeoutKeepsRespondingPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
		tr := NewPeerTracker(test.logger, nil)
		peer := PeerIdFromUint64(1)
		tr.PeerConnected(peer)
		f := NewTrackingFetcher(NewPenalizingFetcher(test.logger, excessHeadersFetcher{}, test.messageListener.peerPenalizer), tr)
		_, err := f.FetchHeaders(t.Context(), 10, 12, peer)
		require.ErrorAs(t, err, new(*ErrTooManyHeaders))
		require.Equal(t, []*PeerId{peer}, tr.ListPeersMayHaveBlockNum(10))
	})
}

func TestAsyncPenaltyAcrossReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		slow := direct.NewMockSentryClient(gomock.NewController(t))
		listener := test.messageListener
		p := NewPeerPenalizer(libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{test.sentryClient, slow}))
		listener.peerPenalizer = p
		stream := expectPeerStream(t, test.sentryClient)
		test.mockSentryStreams()
		startTracker(t, NewPeerTracker(test.logger, listener))
		peer := PeerIdFromUint64(1)
		var kicks, expired atomic.Int32
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				kicks.Add(1)
				return &emptypb.Empty{}, nil
			}).Times(5)
		slow.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				<-ctx.Done()
				expired.Add(1)
				return nil, ctx.Err()
			}).Times(3)
		sendConnections(t, stream, peer)
		synctest.Wait()
		p.penalizeAsync(test.ctx, peer, test.logger)
		synctest.Wait()
		require.Equal(t, int32(1), kicks.Load())
		// Messages and tracker events arrive on independent streams.
		time.Sleep(penaltyTimeout / 4)
		p.penalizeAsync(test.ctx, peer, test.logger)
		synctest.Wait()
		require.Equal(t, int32(2), kicks.Load(), "healthy sentry can kick before the tracker sees Connect")
		require.NoError(t, stream.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Disconnect, PeerId: peer.H512()}))
		sendConnections(t, stream, peer)
		synctest.Wait()
		p.penalizeAsync(test.ctx, peer, test.logger)
		synctest.Wait()
		require.Equal(t, int32(3), kicks.Load())
		time.Sleep(3 * penaltyTimeout / 4)
		synctest.Wait()
		require.Equal(t, int32(1), expired.Load())
		p.penalizeAsync(test.ctx, peer, test.logger)
		synctest.Wait()
		require.Equal(t, int32(4), kicks.Load())
		time.Sleep(penaltyTimeout / 4)
		synctest.Wait()
		require.Equal(t, int32(2), expired.Load(), "first timeout must leave the replacement token intact")
		p.penalizeAsync(test.ctx, peer, test.logger)
		synctest.Wait()
		require.Equal(t, int32(5), kicks.Load())
	})
}

func TestReplayResetKeepsSnapshotAndSurvivesExpiryPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		first := expectPeerStream(t, test.sentryClient)
		next := expectPeerStream(t, test.sentryClient)
		test.mockSentryStreams()
		var snapshots []map[PeerId]int
		var calls int
		defer test.messageListener.RegisterPeerEventObserver(func(*sentryproto.PeerEvent) { calls++ }, WithReplayConnected(test.ctx, func(remaining map[PeerId]int) {
			snapshots = append(snapshots, remaining)
			if len(snapshots) == 2 {
				panic("expiry")
			}
		}))()
		sendConnections(t, first, PeerIdFromUint64(1))
		synctest.Wait()
		require.Len(t, snapshots, 1)
		require.Empty(t, snapshots[0])
		first.Close()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Len(t, snapshots, 2)
		sendConnections(t, next, PeerIdFromUint64(2))
		synctest.Wait()
		require.Equal(t, 2, calls)
	})
}

func TestIncompletePeerIDKeepsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		stream := expectPeerStream(t, test.sentryClient)
		test.mockSentryStreams()
		tracker := NewPeerTracker(test.logger, test.messageListener)
		startTracker(t, tracker)
		bad := PeerIdFromUint64(9).H512()
		bad.Lo.Hi = nil
		require.NoError(t, stream.Send(&sentryproto.PeerEvent{PeerId: bad}))
		sendConnections(t, stream, PeerIdFromUint64(1))
		synctest.Wait()
		require.Equal(t, []*PeerId{PeerIdFromUint64(1)}, tracker.ListPeers())
	})
}

func TestPenaltyCapacityIsPerSentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		slow := direct.NewMockSentryClient(gomock.NewController(t))
		release := make(chan struct{})
		defer close(release)
		slow.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				<-release
				return &emptypb.Empty{}, nil
			}).Times(maxPendingPenalties)
		var calls atomic.Int32
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				calls.Add(1)
				return &emptypb.Empty{}, nil
			}).Times(maxPendingPenalties + 2)
		p := NewPeerPenalizer(libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{slow, test.sentryClient}))
		for i := range maxPendingPenalties {
			p.penalizeAsync(test.ctx, PeerIdFromUint64(uint64(i)), test.logger)
		}
		synctest.Wait()
		time.Sleep(penaltyTimeout)
		synctest.Wait()
		p.penalizeAsync(test.ctx, PeerIdFromUint64(maxPendingPenalties), test.logger)
		synctest.Wait()
		require.ErrorIs(t, p.Penalize(test.ctx, PeerIdFromUint64(maxPendingPenalties+1)), context.DeadlineExceeded)
		require.Equal(t, int32(maxPendingPenalties+2), calls.Load())
	})
}

func TestBALPenalizesHealthySentryBeforeBatchDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		slow := direct.NewMockSentryClient(gomock.NewController(t))
		slow.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *sentryproto.PenalizePeerRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}).Times(maxPendingPenalties)
		const total = 100
		var count atomic.Int32
		test.sentryClient.EXPECT().PenalizePeer(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *sentryproto.PenalizePeerRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
				count.Add(1)
				return &emptypb.Empty{}, nil
			}).Times(total)
		p := NewPeerPenalizer(libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{slow, test.sentryClient}))
		f := NewBALFetcher(test.logger, test.messageListener, NewMessageSender(test.sentryClient), p, NewPeerTracker(test.logger, nil))
		peers := make([]PeerId, total)
		for i := range peers {
			peers[i] = *PeerIdFromUint64(uint64(i + 1))
		}
		ctx, cancel := context.WithTimeout(t.Context(), penaltyTimeout)
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); f.Penalize(ctx, peers) }()
		synctest.Wait()
		assert.Equal(t, int32(total), count.Load(), "healthy sentry must finish before the shared deadline")
		cancel()
		<-done
	})
}

func TestPlainObserverWithStalledSentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newMessageListenerTest(t)
		defer test.ctxCancel()
		slow := direct.NewMockSentryClient(gomock.NewController(t))
		slow.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *emptypb.Empty, _ ...grpc.CallOption) (*sentryproto.HandShakeReply, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
		c := test.sentryClient
		c.EXPECT().HandShake(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.HandShakeReply{Protocol: sentryproto.Protocol_ETH68}, nil)
		c.EXPECT().SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).Return(&sentryproto.SetStatusReply{}, nil)
		events := expectPeerStream(t, c)
		listener := test.messageListener
		listener.sentryClient = libsentry.NewSentryMultiplexer([]sentryproto.SentryClient{slow, c})
		var got *PeerId
		defer listener.RegisterPeerEventObserver(func(e *sentryproto.PeerEvent) { got = PeerIdFromH512(e.PeerId) })()
		go listener.listenPeerEventsBackground(test.ctx)
		peer := PeerIdFromUint64(2)
		sendConnections(t, events, peer)
		synctest.Wait()
		require.Equal(t, peer, got)
	})
}
