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
	"io"
	"iter"
	"testing"
	"testing/synctest"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p-pubsub/partialmessages"
	pubsub_pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	mocknet "github.com/libp2p/go-libp2p/p2p/net/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

// gossipNode is an exchange on a real gossipsub, subscribed to the topic of column 1.
type gossipNode struct {
	*exchange
	host      host.Host
	join      func() // starts the exchange and subscribes to the topic
	topic     *pubsub.Topic
	completed chan []byte // encoded columns that the exchange completed
	full      chan []byte // full columns from other peers, also duplicates
	delivered chan []byte // full columns from other peers that the subscription got
	groupIDs  chan []byte // group IDs as pubsub stores them, only the first ones
}

// recvTracer hands over the full messages and the group ID of every RPC.
type recvTracer struct {
	sendTracer
	full     chan<- []byte
	groupIDs chan<- []byte
}

func (t recvTracer) RecvRPC(rpc *pubsub.RPC) {
	for _, m := range rpc.Publish {
		t.full <- m.Data
	}
	if id := rpc.GetPartial().GetGroupID(); id != nil {
		select {
		case t.groupIDs <- id:
		default:
		}
	}
}
func (recvTracer) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (recvTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}
func (recvTracer) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (recvTracer) OnClosedOutboundStream(peer.ID)                       {}

func newGossipNode(t *testing.T, network mocknet.Mocknet, block blockInfo, partial bool) *gossipNode {
	h, err := network.GenPeer()
	require.NoError(t, err)
	node := &gossipNode{host: h, completed: make(chan []byte, 10), full: make(chan []byte, 10), delivered: make(chan []byte, 10), groupIDs: make(chan []byte, 10)}
	node.exchange = newExchange(t.Context(), &clparams.MainnetBeaconConfig, func() uint64 { return testSlot })

	funcs := nodeFuncs{
		block: func(common.Hash) (blockInfo, bool, error) { return block, true, nil },
		topic: func(_, column uint64) (string, bool) { return testTopic(column), true },
		cells: testPrepare(block.commitments.Len()),
		complete: func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error {
			encoded, err := columns[0].EncodeSSZ(nil)
			assert.NoError(t, err)
			node.completed <- encoded
			return node.topic.Publish(ctx, encoded)
		},
		useful: func(peer.ID) {},
	}

	options := []pubsub.Option{
		pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithNoAuthor(),
		pubsub.WithRawTracer(recvTracer{full: node.full, groupIDs: node.groupIDs}),
		pubsub.WithMessageIdFn(func(m *pubsub_pb.Message) string { return string(m.Data) }),
	}
	var topicOptions []pubsub.TopicOpt
	if partial {
		options = append(options, node.pubsubOptions()...)
		topicOptions = append(topicOptions, pubsub.RequestPartialMessages())
	}
	ps, err := pubsub.NewGossipSub(t.Context(), h, options...)
	require.NoError(t, err)
	node.join = func() {
		if partial {
			node.start(ps, funcs)
		}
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
					node.delivered <- m.Data
				}
			}
		}()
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
		wait(time.Second) // the streams open before the exchange starts
		for _, node := range []*gossipNode{a, b, c, plain} {
			node.join()
		}
		wait(3 * time.Second)

		for _, node := range []*gossipNode{a, b, c} {
			node.addBlock(testRoot, testSlot)
		}
		offerColumn(t, a.exchange, column)
		wait(time.Second)
		for _, node := range []*gossipNode{b, c} {
			require.Len(t, node.completed, 1)
			require.Equal(t, encoded, <-node.completed)
		}
		require.Len(t, plain.full, 1, "a node without partial messages gets the full column")
		require.Len(t, plain.delivered, 1)
		require.Equal(t, encoded, <-plain.delivered)

		late := newGossipNode(t, network, block, true)
		late.join()
		connect(b, late)
		late.addBlock(testRoot, testSlot)
		wait(3 * time.Second)
		require.Len(t, late.completed, 1)

		for _, node := range []*gossipNode{a, b, c, late} {
			require.Empty(t, node.full, "nodes with partial messages do not get the full column")
			require.Zero(t, node.outbound.bytes, "pubsub reports every sent message")
		}
		require.Len(t, plain.full, 1, "the full column comes only once")
		require.NoError(t, network.Close())
	})
}

// connectRaw connects a peer without pubsub, which requests partial messages. It returns the stream to the node.
func connectRaw(t *testing.T, net mocknet.Mocknet, node *gossipNode, handler network.StreamHandler) (host.Host, network.Stream) {
	remote, err := net.GenPeer()
	require.NoError(t, err)
	remote.SetStreamHandler(pubsub.GossipSubID_v13, handler)
	_, err = net.LinkPeers(node.host.ID(), remote.ID())
	require.NoError(t, err)
	_, err = net.ConnectPeers(node.host.ID(), remote.ID())
	require.NoError(t, err)
	stream, err := remote.NewStream(t.Context(), node.host.ID(), pubsub.GossipSubID_v13)
	require.NoError(t, err)
	yes, topic := true, testTopic(1)
	sendRaw(t, stream, &pubsub_pb.RPC{
		Subscriptions: []*pubsub_pb.RPC_SubOpts{{Subscribe: &yes, Topicid: &topic, RequestsPartial: &yes}},
		Control:       &pubsub_pb.ControlMessage{Extensions: &pubsub_pb.ControlExtensions{PartialMessages: &yes}},
	})
	return remote, stream
}

func sendRaw(t *testing.T, stream network.Stream, rpc *pubsub_pb.RPC) {
	_, err := protodelim.MarshalTo(stream, rpc)
	require.NoError(t, err)
}

func TestPubsubCutsLongGroupID(t *testing.T) {
	_, commitments := realCells(t, 1, 2)
	block := blockInfo{root: testRoot, slot: testSlot, version: clparams.GloasVersion, commitments: commitments, needed: []uint64{1}}
	synctest.Test(t, func(t *testing.T) {
		net := mocknet.New()
		node := newGossipNode(t, net, block, true)
		node.join()
		_, stream := connectRaw(t, net, node, func(s network.Stream) { _, _ = io.Copy(io.Discard, s) })
		topic, id := testTopic(1), make([]byte, 1000)
		sendRaw(t, stream, &pubsub_pb.RPC{Partial: &pubsub_pb.PartialMessagesExtension{TopicID: &topic, GroupID: id}})
		wait(time.Second)
		require.Len(t, node.groupIDs, 1)
		require.Equal(t, id[:groupIDLength+1], <-node.groupIDs)
		require.NoError(t, stream.Reset())
		require.NoError(t, net.Close())
	})
}

// Pubsub can report a stream as open after it closed. If the peer then leaves, pubsub does not report the stream as closed.
func TestExchangeForgetsLostStreams(t *testing.T) {
	_, commitments := realCells(t, testBlobs, 2)
	block := blockInfo{root: testRoot, slot: testSlot, version: clparams.GloasVersion, commitments: commitments, needed: []uint64{1}}
	synctest.Test(t, func(t *testing.T) {
		net := mocknet.New()
		net.SetLinkDefaults(mocknet.LinkOptions{Latency: 5 * time.Millisecond})
		node := newGossipNode(t, net, block, true)
		node.join()
		node.addBlock(testRoot, testSlot)
		offerColumn(t, node.exchange, testColumn(1))
		wait(time.Second)

		// The loop is busy for a moment, so the new stream and its end are both ready when it continues.
		busyLoop := func() {
			require.NoError(t, node.publishPartial(testTopic(1), groupIDOf(common.Hash{7}, testSlot), func(peerStates, func(peer.ID) bool) iter.Seq2[peer.ID, partialmessages.PublishAction] {
				time.Sleep(90 * time.Millisecond)
				return func(func(peer.ID, partialmessages.PublishAction) bool) {}
			}))
		}
		topic := testTopic(1)
		for range 20 {
			remote, stream := connectRaw(t, net, node, func(s network.Stream) { _ = s.Reset() })
			for range 3 {
				busyLoop()
				sendRaw(t, stream, &pubsub_pb.RPC{
					Partial: &pubsub_pb.PartialMessagesExtension{TopicID: &topic, GroupID: testGroupID, PartsMetadata: encodeTestMetadata(t, bits(testBlobs), bits(testBlobs, 0, 1, 2))},
				})
				time.Sleep(20 * time.Millisecond)
			}
			require.NoError(t, net.UnlinkPeers(node.host.ID(), remote.ID()))
			require.NoError(t, net.DisconnectPeers(node.host.ID(), remote.ID()))
			wait(time.Minute)
		}
		require.Empty(t, node.outbound.streams)
		require.Zero(t, node.outbound.bytes)
		require.NoError(t, net.Close())
	})
}
