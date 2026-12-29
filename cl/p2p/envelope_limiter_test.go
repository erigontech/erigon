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
	"encoding/hex"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/net/mock"
	"github.com/libp2p/go-msgio"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
)

var testForkDigests = map[string]clparams.StateVersion{
	"00000000": clparams.GloasVersion,
	"11111111": clparams.GloasVersion,
}

func TestEnvelopesOverThePeerBudgetAreAcceptedFromAnotherPeer(t *testing.T) {
	t.Parallel()
	for _, junkCount := range []int{4, 100} {
		t.Run(fmt.Sprintf("junk=%d", junkCount), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			mn, err := mocknet.FullMeshLinked(3)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, mn.Close()) })
			hosts := mn.Hosts()
			node, attacker, honest := hosts[0], hosts[1], hosts[2]
			for _, h := range []host.Host{attacker, honest} {
				h.SetStreamHandler(pubsub.GossipSubID_v11, func(s network.Stream) {
					defer s.Close()
					_, _ = io.Copy(io.Discard, s)
				})
			}

			manager := newTestManager(t, "mainnet")
			beaconConfig := manager.cfg.BeaconConfig
			digest, err := manager.ethClock.ComputeForkDigest(beaconConfig.GloasForkEpoch)
			require.NoError(t, err)
			topic := "/eth2/" + hex.EncodeToString(digest[:]) + "/" + gossip.TopicNameExecutionPayload + "/" + gossip.SSZSnappyCodec
			opts, err := manager.pubsubOptions(beaconConfig)
			require.NoError(t, err)
			// One worker and an inline validator validate the messages in the order of arrival.
			ps, err := pubsub.NewGossipSub(ctx, node, append(opts, pubsub.WithValidateWorkers(1))...)
			require.NoError(t, err)
			validated := make(chan *pubsub.Message, junkCount+2)
			require.NoError(t, ps.RegisterTopicValidator(topic, func(_ context.Context, _ peer.ID, msg *pubsub.Message) pubsub.ValidationResult {
				validated <- msg
				if string(msg.Data) == "real" {
					return pubsub.ValidationAccept
				}
				return pubsub.ValidationIgnore
			}, pubsub.WithValidatorInline(true)))
			joined, err := ps.Join(topic)
			require.NoError(t, err)
			_, err = joined.Subscribe()
			require.NoError(t, err)
			require.NoError(t, mn.ConnectAllButSelf())

			publish := func(from host.Host, data ...string) {
				rpc := &pb.RPC{}
				for _, d := range data {
					rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &topic, Data: []byte(d)})
				}
				frame, err := proto.Marshal(rpc)
				require.NoError(t, err)
				s, err := from.NewStream(ctx, node.ID(), pubsub.GossipSubID_v11)
				require.NoError(t, err)
				t.Cleanup(func() { _ = s.Close() })
				require.NoError(t, msgio.NewVarintWriter(s).WriteMsg(frame))
			}
			next := func() *pubsub.Message {
				select {
				case msg := <-validated:
					return msg
				case <-ctx.Done():
					t.Fatal("no message reached the validator")
					return nil
				}
			}

			envelopes := make([]string, 0, junkCount+1)
			for i := range junkCount {
				envelopes = append(envelopes, fmt.Sprintf("junk-%d", i))
			}
			publish(attacker, append(envelopes, "real")...)
			// The event loop handles one RPC at a time, so the honest peer's RPC comes after the attacker's.
			msg := next()
			publish(honest, "real")

			junk := 0
			for string(msg.Data) != "real" {
				junk++
				msg = next()
			}
			require.Equal(t, 4, junk, "junk envelopes that reached the validator")
			require.Equal(t, honest.ID(), msg.ReceivedFrom, "the peer whose real envelope was validated")
			require.Empty(t, validated)
		})
	}
}

func rpcWithMessages(topicsAndData ...[2]string) *pubsub.RPC {
	rpc := &pubsub.RPC{}
	for _, m := range topicsAndData {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &m[0], Data: []byte(m[1])})
	}
	return rpc
}

func TestEnvelopeInspectorDropsOnlyEnvelopesOverTheBudget(t *testing.T) {
	t.Parallel()
	const envelope = "/eth2/00000000/execution_payload/ssz_snappy"
	const otherDigest = "/eth2/11111111/execution_payload/ssz_snappy"
	const bid = "/eth2/00000000/execution_payload_bid/ssz_snappy"
	const block = "/eth2/00000000/beacon_block/ssz_snappy"
	const unknown = "/other/execution_payload/ssz_snappy"
	// Duplicates and other fork digests use the same budget.
	rpc := rpcWithMessages(
		[2]string{unknown, "i"}, [2]string{envelope, "a"}, [2]string{bid, "b"}, [2]string{envelope, "a"}, [2]string{otherDigest, "c"},
		[2]string{block, "d"}, [2]string{envelope, "e"}, [2]string{envelope, "a"}, [2]string{bid, "f"},
		[2]string{otherDigest, "g"}, [2]string{block, "h"}, [2]string{unknown, "j"},
	)
	subscribe, topic := true, envelope
	rpc.Subscriptions = []*pb.RPC_SubOpts{{Subscribe: &subscribe, Topicid: &topic}}
	rpc.Control = &pb.ControlMessage{Graft: []*pb.ControlGraft{{TopicID: &topic}}}
	want := rpcWithMessages(
		[2]string{unknown, "i"}, [2]string{envelope, "a"}, [2]string{bid, "b"}, [2]string{envelope, "a"}, [2]string{otherDigest, "c"},
		[2]string{block, "d"}, [2]string{envelope, "e"}, [2]string{bid, "f"}, [2]string{block, "h"},
		[2]string{unknown, "j"},
	)
	wantRest := proto.Clone(&pb.RPC{Subscriptions: rpc.Subscriptions, Control: rpc.Control})

	require.NoError(t, newEnvelopeInspector(testForkDigests)("peer", rpc))
	require.Equal(t, want.Publish, rpc.Publish)
	gotRest := &pb.RPC{Subscriptions: rpc.Subscriptions, Control: rpc.Control}
	require.True(t, proto.Equal(wantRest, gotRest), "subscriptions or control changed: %v", gotRest)
}

func TestEnvelopeInspectorBudgetIsPerPeerAndRefills(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		inspect := newEnvelopeInspector(testForkDigests)
		accepted := func(from peer.ID) int {
			envelope := [2]string{"/eth2/00000000/execution_payload/ssz_snappy", "a"}
			rpc := rpcWithMessages(envelope, envelope, envelope, envelope, envelope, envelope)
			require.NoError(t, inspect(from, rpc))
			return len(rpc.Publish)
		}
		require.Equal(t, 4, accepted("first"))
		require.Equal(t, 0, accepted("first"))
		require.Equal(t, 4, accepted("second"))
		time.Sleep(time.Second) // fake clock
		require.Equal(t, 2, accepted("first"))
		time.Sleep(time.Minute)
		require.Equal(t, 4, accepted("first"))
	})
}
