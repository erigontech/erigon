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
	"slices"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/gossip"
)

// newEnvelopeInspector removes the execution payload envelopes over the sender's budget from an incoming RPC. Junk
// envelopes for an unknown block are costly to check and carry no score penalty. They are limited here and not in the
// validator because gossipsub marks a message as seen before validation: a message dropped in the validator stays
// seen, and the copies from other peers are dropped too. An honest peer normally sends one envelope per slot, but
// delayed relays and IWANT replies can come in a short burst.
func newEnvelopeInspector() func(peer.ID, *pubsub.RPC) error {
	limiter := gossip.NewPeerLimiter(2, 4, time.Now)
	return func(from peer.ID, rpc *pubsub.RPC) error {
		rpc.Publish = slices.DeleteFunc(rpc.Publish, func(msg *pb.Message) bool {
			return gossip.ExtractTopicName(msg.GetTopic()) == gossip.TopicNameExecutionPayload && !limiter.Allow(string(from))
		})
		// An error would drop the whole RPC, with its control messages and other topics.
		return nil
	}
}
