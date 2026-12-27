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

package partialcolumns

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsub_pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/common"
)

// gossipNode is an exchange on a real gossipsub, subscribed to the topic of column 1.
type gossipNode struct {
	*exchange
	host     host.Host
	topic    *pubsub.Topic
	complete atomic.Int32 // columns that the exchange completed
	full     atomic.Int32 // full columns from other peers
}

func newGossipNode(t *testing.T, network mocknet.Mocknet, partial bool) *gossipNode {
	h, err := network.GenPeer()
	require.NoError(t, err)
	node := &gossipNode{host: h}
	node.exchange = newExchange(t.Context(), exchangeConfig{
		beacon:            &clparams.MainnetBeaconConfig,
		heartbeatInterval: pubsub.GossipSubHeartbeatInterval,
		currentSlot:       func() uint64 { return testSlot },
		block: func(root common.Hash) (blockInfo, bool) {
			return testBlock(root, testSlot, testBlobs, 1), root == testRoot
		},
		topic: func(_, column uint64) (string, bool) { return testTopic(column), true },
		cells: testPrepare,
		complete: func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error {
			node.complete.Add(int32(len(columns)))
			encoded, err := columns[0].EncodeSSZ(nil)
			require.NoError(t, err)
			return node.topic.Publish(ctx, encoded)
		},
	})
	node.assembler.verify = func([]das.PartialCell, *solid.ListSSZ[*cltypes.KZGCommitment]) error { return nil }

	options := []pubsub.Option{
		pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithNoAuthor(),
		pubsub.WithMessageIdFn(func(m *pubsub_pb.Message) string { return string(m.Data) }),
	}
	var topicOptions []pubsub.TopicOpt
	if partial {
		options = append(options, node.pubsubOptions()...)
		topicOptions = append(topicOptions, pubsub.RequestPartialMessages())
	}
	ps, err := pubsub.NewGossipSub(t.Context(), h, options...)
	require.NoError(t, err)
	node.topic, err = ps.Join(testTopic(1), topicOptions...)
	require.NoError(t, err)
	subscription, err := node.topic.Subscribe()
	require.NoError(t, err)
	go func() {
		for {
			m, err := subscription.Next(t.Context())
			if err != nil {
				return
			}
			if m.ReceivedFrom != h.ID() {
				node.full.Add(1)
			}
		}
	}()
	if partial {
		node.start(ps)
	}
	return node
}

func TestExchangeOverGossipsub(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := mocknet.New()
		connect := func(a, b *gossipNode) {
			_, err := network.LinkPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
			_, err = network.ConnectPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
		}
		a, b, c := newGossipNode(t, network, true), newGossipNode(t, network, true), newGossipNode(t, network, true)
		plain := newGossipNode(t, network, false)
		connect(a, b)
		connect(b, c)
		connect(c, plain)
		wait(3 * time.Second)

		for _, node := range []*gossipNode{a, b, c} {
			require.NoError(t, node.addBlock(testRoot))
		}
		require.NoError(t, a.addColumn(testColumn(1)))
		wait(time.Second)
		for _, node := range []*gossipNode{b, c} {
			require.EqualValues(t, 1, node.complete.Load())
		}
		require.EqualValues(t, 1, plain.full.Load(), "a node without partial messages gets the full column")

		late := newGossipNode(t, network, true)
		connect(b, late)
		require.NoError(t, late.addBlock(testRoot))
		wait(3 * time.Second)
		require.EqualValues(t, 1, late.complete.Load())

		for _, node := range []*gossipNode{a, b, c, late} {
			require.Zero(t, node.full.Load(), "nodes with partial messages do not get the full column")
		}
		require.NoError(t, network.Close())
	})
}
