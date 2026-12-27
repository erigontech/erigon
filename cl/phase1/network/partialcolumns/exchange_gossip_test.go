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
	"github.com/erigontech/erigon/common"
)

// gossipNode is an exchange on a real gossipsub, subscribed to the topic of column 1.
type gossipNode struct {
	*exchange
	host      host.Host
	topic     *pubsub.Topic
	completed chan []byte  // encoded columns that the exchange completed
	full      atomic.Int32 // full columns from other peers
}

func newGossipNode(t *testing.T, network mocknet.Mocknet, block blockInfo, partial bool) *gossipNode {
	h, err := network.GenPeer()
	require.NoError(t, err)
	node := &gossipNode{host: h, completed: make(chan []byte, 10)}
	node.exchange = newExchange(t.Context(), exchangeConfig{
		beacon:            &clparams.MainnetBeaconConfig,
		heartbeatInterval: pubsub.GossipSubHeartbeatInterval,
		currentSlot:       func() uint64 { return testSlot },
		block:             func(common.Hash) (blockInfo, error) { return block, nil },
		topic:             func(_, column uint64) (string, bool) { return testTopic(column), true },
		cells:             testPrepare,
		complete: func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error {
			encoded, err := columns[0].EncodeSSZ(nil)
			require.NoError(t, err)
			node.completed <- encoded
			return node.topic.Publish(ctx, encoded)
		},
	})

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
	cells, commitments := realCells(t, 2, 2)
	block := blockInfo{root: testRoot, slot: testSlot, version: clparams.GloasVersion, commitments: commitments, needed: []uint64{1}}
	column := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
	column.Index, column.Slot, column.BeaconBlockRoot = 1, testSlot, testRoot
	for _, cell := range cells {
		if cell.Column == 1 {
			column.Column.Append(cell.Cell)
			column.KzgProofs.Append(cell.Proof)
		}
	}
	encoded, err := column.EncodeSSZ(nil)
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		network := mocknet.New()
		connect := func(a, b *gossipNode) {
			_, err := network.LinkPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
			_, err = network.ConnectPeers(a.host.ID(), b.host.ID())
			require.NoError(t, err)
		}
		a, b, c := newGossipNode(t, network, block, true), newGossipNode(t, network, block, true), newGossipNode(t, network, block, true)
		plain := newGossipNode(t, network, block, false)
		connect(a, b)
		connect(b, c)
		connect(c, plain)
		wait(3 * time.Second)

		for _, node := range []*gossipNode{a, b, c} {
			require.NoError(t, node.addBlock(testRoot))
		}
		require.NoError(t, a.addColumn(column))
		wait(time.Second)
		for _, node := range []*gossipNode{b, c} {
			require.Len(t, node.completed, 1)
			require.Equal(t, encoded, <-node.completed)
		}
		require.EqualValues(t, 1, plain.full.Load(), "a node without partial messages gets the full column")

		late := newGossipNode(t, network, block, true)
		connect(b, late)
		require.NoError(t, late.addBlock(testRoot))
		wait(3 * time.Second)
		require.Len(t, late.completed, 1)

		for _, node := range []*gossipNode{a, b, c, late} {
			require.Zero(t, node.full.Load(), "nodes with partial messages do not get the full column")
		}
		require.NoError(t, network.Close())
	})
}
