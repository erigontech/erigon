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

	lru "github.com/hashicorp/golang-lru/v2"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/time/rate"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
)

// Junk envelopes for an unknown block are costly to check and carry no score penalty. They are limited here and not
// in the validator because gossipsub marks a message as seen before validation: a message dropped in the validator
// stays seen, and the copies from other peers are dropped too. An honest peer normally sends one envelope per slot,
// but delayed relays and IWANT replies can come in a short burst.
const (
	envelopesPerSecond  = 2
	envelopeBurst       = 4
	envelopeLimiterSize = 1024 // peers
)

// newEnvelopeInspector removes the execution payload envelopes over the sender's budget from an incoming RPC.
func newEnvelopeInspector(forkDigests map[string]clparams.StateVersion) func(peer.ID, *pubsub.RPC) error {
	topics := make(map[string]struct{}, len(forkDigests))
	for digest := range forkDigests {
		topics["/eth2/"+digest+"/"+gossip.TopicNameExecutionPayload+"/"+gossip.SSZSnappyCodec] = struct{}{}
	}
	limiters, err := lru.New[peer.ID, *rate.Limiter](envelopeLimiterSize)
	if err != nil {
		panic(err) // only for a size below 1
	}
	return func(from peer.ID, rpc *pubsub.RPC) error {
		now := time.Now()
		rpc.Publish = slices.DeleteFunc(rpc.Publish, func(msg *pb.Message) bool {
			if _, ok := topics[msg.GetTopic()]; !ok {
				return false
			}
			limiter, ok := limiters.Get(from)
			if !ok {
				limiter = rate.NewLimiter(envelopesPerSecond, envelopeBurst)
				limiters.Add(from, limiter)
			}
			return !limiter.AllowN(now, 1)
		})
		// An error would drop the whole RPC, with its control messages and other topics.
		return nil
	}
}
