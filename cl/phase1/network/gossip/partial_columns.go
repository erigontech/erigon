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
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// PartialColumns exchanges the cells of data columns with peers over partial messages.
type PartialColumns interface {
	// NeedsColumn reports whether the node needs the column. If so, its topics request partial messages when they are
	// subscribed.
	NeedsColumn(column uint64) bool
	// OfferColumn takes an encoded column that the node published or accepted in full on a topic with partial messages.
	// Pubsub does not send it to peers that request partial messages on the topic.
	OfferColumn(encoded []byte, version clparams.StateVersion) error
}

// SetPartialColumns turns on partial messages for the data columns of Gloas and later forks. Call it before the services
// are registered.
func (g *GossipManager) SetPartialColumns(p PartialColumns) {
	g.partialColumns = p
	g.subscriptions.setWantsPartial(func(topic string) bool {
		name := gossip.ExtractTopicName(topic)
		if !gossip.IsTopicDataColumnSidecar(name) {
			return false
		}
		digest, err := forkDigestOfTopic(topic)
		if err != nil {
			return false
		}
		version, err := g.ethClock.StateVersionByForkDigest(digest)
		return err == nil && version >= clparams.GloasVersion && p.NeedsColumn(uint64(extractSubnetIndexByGossipTopic(name)))
	})
}

// PartialColumnTopic returns the topic of a data column at the slot. It returns false if the topic does not use partial
// messages.
func (g *GossipManager) PartialColumnTopic(slot, column uint64) (string, bool) {
	digest, err := g.ethClock.ComputeForkDigest(slot / g.beaconConfig.SlotsPerEpoch)
	if err != nil {
		return "", false
	}
	topic := composeTopic(digest, gossip.TopicNameDataColumnSidecar(column))
	return topic, g.subscriptions.isPartial(topic)
}

func (g *GossipManager) offerPartialColumn(topic string, digest common.Bytes4, encoded []byte) {
	if g.partialColumns == nil || !gossip.IsTopicDataColumnSidecar(gossip.ExtractTopicName(topic)) || !g.subscriptions.isPartial(topic) {
		return
	}
	version, err := g.ethClock.StateVersionByForkDigest(digest)
	if err == nil {
		err = g.partialColumns.OfferColumn(encoded, version)
	}
	if err != nil {
		log.Debug("[GossipManager] column not offered to peers with partial messages", "topic", topic, "err", err)
	}
}
