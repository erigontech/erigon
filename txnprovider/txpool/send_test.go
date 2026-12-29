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

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

func TestNewPeerAnnouncementsBoundStalledSentry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stalled := sentryproto.NewMockSentryClient(ctrl)
		healthy := sentryproto.NewMockSentryClient(ctrl)
		peers := toPeerIDs(1, 2)
		const n = 4096
		types, sizes, hashes := make([]byte, n), make([]uint32, n), make([]byte, 32*n)
		sender := NewSend(t.Context(), []sentryproto.SentryClient{stalled, healthy}, log.New())

		stalled.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, req *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				if req.PeerId == peers[0] {
					time.Sleep(time.Second)
					return nil, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}).Times(4)
		var received []PeerID
		healthy.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, req *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				received = append(received, req.PeerId)
				return nil, nil
			}).Times(8)

		for range 2 {
			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				sender.PropagatePooledTxnsToPeersList(peers, types, sizes, hashes)
			}()
			synctest.Wait()
			require.Len(t, received, 4)
			require.Equal(t, []PeerID{peers[0], peers[1], peers[0], peers[1]}, received)
			received = nil
			<-done
			require.Equal(t, time.Second+sentrySendTimeout, time.Since(start))
		}
	})
}

func TestNewPeerAnnouncementsAllowSlowProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := sentryproto.NewMockSentryClient(gomock.NewController(t))
		peers := toPeerIDs(make([]byte, 50)...)
		const n = 30_000
		types, sizes, hashes := make([]byte, n), make([]uint32, n), make([]byte, 32*n)
		client.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				time.Sleep(10 * time.Millisecond)
				return nil, nil
			}).Times(len(peers) * len(announcementPackets(types, sizes, hashes)))
		sender := NewSend(t.Context(), []sentryproto.SentryClient{client}, log.New())
		sender.PropagatePooledTxnsToPeersList(peers, types, sizes, hashes)
	})
}

func TestNewPeerAnnouncementsStopOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := sentryproto.NewMockSentryClient(gomock.NewController(t))
		client.EXPECT().SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
		sender := NewSend(ctx, []sentryproto.SentryClient{client}, log.New())
		done := make(chan struct{})
		go func() {
			defer close(done)
			sender.PropagatePooledTxnsToPeersList(toPeerIDs(1, 2), []byte{0}, []uint32{10}, toHashes(1))
		}()
		synctest.Wait()
		start := time.Now()
		cancel()
		<-done
		require.Equal(t, start, time.Now())
	})
}

func TestCancelledPoolSkipsSentryRPCs(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := sentryproto.NewMockSentryClient(gomock.NewController(t))
	sender := NewSend(ctx, []sentryproto.SentryClient{client}, log.New())
	sender.PropagatePooledTxnsToPeersList(toPeerIDs(1), []byte{0}, []uint32{10}, toHashes(1))
	sender.BroadcastPooledTxns(testRlps(1), 1)
}

func TestPooledTxnsBoundStalledRandomSend(t *testing.T) {
	for _, kind := range []string{"broadcast", "announce"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				stalled := sentryproto.NewMockSentryClient(ctrl)
				stalled.EXPECT().SendMessageToRandomPeers(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(ctx context.Context, _ *sentryproto.SendMessageToRandomPeersRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
						if _, ok := ctx.Deadline(); !ok {
							t.Error("missing send deadline")
							return nil, nil
						}
						<-ctx.Done()
						return nil, ctx.Err()
					})
				start := time.Now()
				healthy := sentryproto.NewMockSentryClient(ctrl)
				var sentAt time.Time
				healthy.EXPECT().SendMessageToRandomPeers(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, _ *sentryproto.SendMessageToRandomPeersRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
						sentAt = time.Now()
						return &sentryproto.SentPeers{Peers: []*typesproto.H512{{}}}, nil
					})
				other := sentryproto.NewMockSentryClient(ctrl)
				other.EXPECT().SendMessageToRandomPeers(gomock.Any(), gomock.Any(), gomock.Any()).
					Return(&sentryproto.SentPeers{Peers: []*typesproto.H512{{}, {}}}, nil)
				sender := NewSend(t.Context(), []sentryproto.SentryClient{stalled, healthy, other}, log.New())

				var counts []int
				if kind == "broadcast" {
					counts = sender.BroadcastPooledTxns(testRlps(2), 2)
				} else {
					counts = sender.AnnouncePooledTxns([]byte{0, 1}, []uint32{10, 15}, toHashes(1, 42), 2)
				}
				require.Equal(t, []int{3, 3}, counts)
				require.Equal(t, start, sentAt)
				require.Equal(t, sentrySendTimeout, time.Since(start))
			})
		})
	}
}
