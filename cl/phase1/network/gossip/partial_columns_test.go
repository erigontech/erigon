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

package gossip

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p-pubsub/partialmessages"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/p2p/mock_services"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

var (
	fuluDigest  = common.Bytes4{6}
	gloasDigest = common.Bytes4{7}
)

type offeredColumn struct {
	encoded string
	version clparams.StateVersion
}

type testPartialColumns struct {
	mu      sync.Mutex
	needed  []uint64
	offered []offeredColumn
	verdict error // of the column service
}

func (p *testPartialColumns) NeedsColumn(column uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Contains(p.needed, column)
}

func (p *testPartialColumns) setNeeded(columns ...uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.needed = columns
}

func (p *testPartialColumns) OfferColumn(encoded []byte, version clparams.StateVersion) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offered = append(p.offered, offeredColumn{string(encoded), version})
	return errors.New("only logged")
}

func (p *testPartialColumns) take() []offeredColumn {
	p.mu.Lock()
	defer p.mu.Unlock()
	offered := p.offered
	p.offered = nil
	return offered
}

// newPartialGossipManager returns a manager that joined the topics of the data columns 0 to 3 for two forks. It needs
// columns 1 and 2.
func newPartialGossipManager(t *testing.T) (*GossipManager, *testPartialColumns, host.Host) {
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	ps, err := pubsub.NewGossipSub(t.Context(), h, pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor(),
		pubsub.WithMessageIdFn(func(m *pb.Message) string { return string(m.Data) }),
		pubsub.WithPeerScore(&pubsub.PeerScoreParams{
			Topics:           make(map[string]*pubsub.TopicScoreParams),
			AppSpecificScore: func(peer.ID) float64 { return 0 },
			DecayInterval:    time.Second,
			DecayToZero:      0.01,
		}, &pubsub.PeerScoreThresholds{}),
		pubsub.WithPartialMessagesExtension(&partialmessages.PartialMessagesExtension[struct{}]{
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
			OnIncomingRPC:      func(peer.ID, map[peer.ID]struct{}, *pb.PartialMessagesExtension) error { return nil },
			OnEmitGossip:       func(string, []byte, []peer.ID, map[peer.ID]struct{}) {},
			GroupTTLByHeatbeat: 1,
		}))
	require.NoError(t, err)

	ctrl := gomock.NewController(t)
	p2p := mock_services.NewMockP2PManager(ctrl)
	p2p.EXPECT().Pubsub().Return(ps).AnyTimes()
	p2p.EXPECT().Host().Return(h).AnyTimes()
	p2p.EXPECT().MarkPeerUseful(gomock.Any()).AnyTimes()
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentEpoch().Return(uint64(1)).AnyTimes()
	clock.EXPECT().CurrentForkDigest().Return(gloasDigest, nil).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).DoAndReturn(func(epoch uint64) (common.Bytes4, error) {
		return []common.Bytes4{fuluDigest, gloasDigest}[epoch], nil
	}).AnyTimes()
	clock.EXPECT().StateVersionByForkDigest(gomock.Any()).DoAndReturn(func(digest common.Bytes4) (clparams.StateVersion, error) {
		return map[common.Bytes4]clparams.StateVersion{fuluDigest: clparams.FuluVersion, gloasDigest: clparams.GloasVersion}[digest], nil
	}).AnyTimes()

	networkConfig := clparams.NetworkConfigs[1]
	gm := &GossipManager{
		p2p:            p2p,
		beaconConfig:   &clparams.MainnetBeaconConfig,
		networkConfig:  &networkConfig,
		ethClock:       clock,
		wantedExpiries: make(map[string]time.Time),
		stats:          newGossipMessageStats(),
		subscriptions:  NewTopicSubscriptions(t.Context(), p2p),
	}
	partial := &testPartialColumns{needed: []uint64{1, 2}}
	gm.SetPartialColumns(partial)
	validator := gm.newPubsubValidator(&mockService{
		processFunc: func(_ context.Context, _ *uint64, _ any) error { return partial.verdict },
	})
	for _, digest := range []common.Bytes4{fuluDigest, gloasDigest} {
		for column := range uint64(4) {
			_, err := gm.joinTopic(digest, gossip.TopicNameDataColumnSidecar(column), validator)
			require.NoError(t, err)
		}
		_, err := gm.joinTopic(digest, gossip.TopicNameBeaconBlock, validator)
		require.NoError(t, err)
	}
	return gm, partial, h
}

func TestPartialColumnTopics(t *testing.T) {
	gm, partial, h := newPartialGossipManager(t)

	// The peer sees the options of the topics.
	requested := make(chan *pb.RPC_SubOpts, 100)
	peerHost, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peerHost.Close()) })
	_, err = pubsub.NewGossipSub(t.Context(), peerHost, pubsub.WithAppSpecificRpcInspector(func(_ peer.ID, rpc *pubsub.RPC) error {
		for _, sub := range rpc.GetSubscriptions() {
			requested <- sub
		}
		return nil
	}))
	require.NoError(t, err)
	require.NoError(t, peerHost.Connect(t.Context(), peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}))

	_, ok := gm.PartialColumnTopic(32, 1)
	require.False(t, ok, "not subscribed yet")
	expiry := time.Unix(0, math.MaxInt64)
	for column := range uint64(4) {
		if column != 2 {
			require.NoError(t, gm.SubscribeWithExpiry(gossip.TopicNameDataColumnSidecar(column), expiry))
		}
	}
	require.NoError(t, gm.SubscribeWithExpiry(gossip.TopicNameBeaconBlock, expiry))

	want := map[string]bool{
		composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(1)): true,
		composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(0)): false, // not needed
		composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(3)): false,
		composeTopic(gloasDigest, gossip.TopicNameBeaconBlock):          false,
		composeTopic(fuluDigest, gossip.TopicNameDataColumnSidecar(0)):  false,
		composeTopic(fuluDigest, gossip.TopicNameDataColumnSidecar(1)):  false,
		composeTopic(fuluDigest, gossip.TopicNameDataColumnSidecar(3)):  false,
		composeTopic(fuluDigest, gossip.TopicNameBeaconBlock):           false,
	}
	got := make(map[string]bool)
	for len(got) < len(want) {
		select {
		case sub := <-requested:
			got[sub.GetTopicid()] = sub.GetRequestsPartial()
		case <-time.After(10 * time.Second):
			t.Fatal("the peer did not get every subscription", got)
		}
	}
	require.Equal(t, want, got)

	topic, ok := gm.PartialColumnTopic(32, 1)
	require.True(t, ok)
	require.Equal(t, composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(1)), topic)
	for _, column := range []uint64{0, 2, 3} {
		_, ok = gm.PartialColumnTopic(32, column)
		require.False(t, ok)
	}
	_, ok = gm.PartialColumnTopic(31, 1)
	require.False(t, ok, "Fulu")

	// A topic keeps its option while it is subscribed.
	partial.setNeeded(0, 2)
	for column := range uint64(4) {
		require.NoError(t, gm.SubscribeWithExpiry(gossip.TopicNameDataColumnSidecar(column), expiry))
	}
	for column, want := range []bool{false, true, true, false} {
		_, ok = gm.PartialColumnTopic(32, uint64(column))
		require.Equal(t, want, ok, column)
	}
}

func TestPartialColumnsAreOffered(t *testing.T) {
	gm, partial, _ := newPartialGossipManager(t)
	expiry := time.Unix(0, math.MaxInt64)
	for _, column := range []uint64{1, 3} {
		require.NoError(t, gm.SubscribeWithExpiry(gossip.TopicNameDataColumnSidecar(column), expiry))
	}
	receive := func(digest common.Bytes4, column uint64) pubsub.ValidationResult {
		topic := composeTopic(digest, gossip.TopicNameDataColumnSidecar(column))
		return gm.subscriptions.Get(topic).validator(t.Context(), "peer", createMockMessage(topic, utils.CompressSnappy([]byte("received"))))
	}
	offered := []offeredColumn{{"received", clparams.GloasVersion}}
	require.Equal(t, pubsub.ValidationAccept, receive(gloasDigest, 1))
	require.Equal(t, offered, partial.take())
	require.Equal(t, pubsub.ValidationAccept, receive(fuluDigest, 1))
	require.Equal(t, pubsub.ValidationAccept, receive(gloasDigest, 3))
	require.Empty(t, partial.take(), "these topics have full columns only")
	for _, verdict := range []error{errors.New("ignore"), errors.New("invalid")} {
		partial.verdict = verdict
		require.NotEqual(t, pubsub.ValidationAccept, receive(gloasDigest, 1))
		require.Empty(t, partial.take())
	}

	publish := func(digest common.Bytes4, column uint64) error {
		return gm.PublishToForkDigest(t.Context(), digest, gossip.TopicNameDataColumnSidecar(column), []byte("published"))
	}
	offered = []offeredColumn{{"published", clparams.GloasVersion}}
	require.NoError(t, publish(gloasDigest, 1))
	require.Equal(t, offered, partial.take())
	require.NoError(t, publish(fuluDigest, 1))
	require.NoError(t, publish(gloasDigest, 3))
	require.Empty(t, partial.take())

	topic := composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(1))
	require.NoError(t, gm.subscriptions.Unsubscribe(topic))
	require.NoError(t, gm.subscriptions.GetTopic(topic).Close())
	require.ErrorIs(t, publish(gloasDigest, 1), pubsub.ErrTopicClosed)
	require.Equal(t, offered, partial.take(), "peers can request the cells also if the publish failed")
}

func TestPublishWithReplacedTopicHandle(t *testing.T) {
	gm, _, _ := newPartialGossipManager(t)
	topic := composeTopic(gloasDigest, gossip.TopicNameDataColumnSidecar(1))
	handle := gm.subscriptions.GetTopic(topic)
	require.NoError(t, gm.subscriptions.publish(t.Context(), handle, []byte("1")))
	require.NoError(t, gm.subscriptions.SubscribeWithExpiry(topic, time.Unix(0, math.MaxInt64)))
	require.ErrorIs(t, handle.Publish(t.Context(), []byte("2")), pubsub.ErrTopicClosed)
	require.NoError(t, gm.subscriptions.publish(t.Context(), handle, []byte("2")))

	require.NoError(t, gm.subscriptions.Remove(topic))
	require.ErrorIs(t, gm.subscriptions.publish(t.Context(), handle, []byte("3")), pubsub.ErrTopicClosed)
}
