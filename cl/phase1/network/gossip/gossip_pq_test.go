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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	gossipnames "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func newPQTestGossipManager(t *testing.T, pqForkEpoch uint64, digest common.Bytes4) *GossipManager {
	ctrl := gomock.NewController(t)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.PQForkEpoch = 0, 0, 0, 0, pqForkEpoch
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().CurrentForkDigest().Return(digest, nil).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetEpochAtSlot(gomock.Any()).DoAndReturn(func(slot uint64) uint64 { return slot / cfg.SlotsPerEpoch }).AnyTimes()
	clock.EXPECT().ComputeForkDigest(gomock.Any()).Return(digest, nil).AnyTimes()
	return NewScoredGossipManagerForTest(t, ctrl, clock, &cfg)
}

func TestSubscribeUpcomingTopicsSkipsTopicsRemovedAtPQ(t *testing.T) {
	gloasDigest := common.Bytes4{0x11, 0x22, 0x33, 0x44}
	pqDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	gm := newPQTestGossipManager(t, 10, gloasDigest)

	names := []string{
		gossipnames.TopicNameBeaconBlock,
		gossipnames.TopicNameVoluntaryExit,
		gossipnames.TopicNameSyncCommittee(1),
		gossipnames.TopicNameBeaconAttestation(3),
		gossipnames.TopicNameBeaconAttestation(20),
	}
	_, _, err := gm.registerGossipService(&mockService{namesFunc: func() []string { return names }})
	require.NoError(t, err)
	for _, name := range names {
		require.NotNil(t, gm.subscriptions.Get(composeTopic(gloasDigest, name)), name)
	}

	require.NoError(t, gm.subscribeUpcomingTopics(pqDigest, clparams.PQVersion))
	for _, name := range names {
		removed := name != gossipnames.TopicNameBeaconBlock && name != gossipnames.TopicNameBeaconAttestation(3)
		require.Equal(t, removed, gm.subscriptions.Get(composeTopic(pqDigest, name)) == nil, name)
	}
}

func TestRegisterGossipServiceSkipsTopicsRemovedAtPQ(t *testing.T) {
	pqDigest := common.Bytes4{0xaa, 0xbb, 0xcc, 0xdd}
	gm := newPQTestGossipManager(t, 0, pqDigest)

	_, _, err := gm.registerGossipService(&mockService{namesFunc: func() []string {
		return []string{gossipnames.TopicNameBlsToExecutionChange, gossipnames.TopicNameBeaconAttestation(15), gossipnames.TopicNameBeaconAttestation(16)}
	}})
	require.NoError(t, err)
	require.Nil(t, gm.subscriptions.Get(composeTopic(pqDigest, gossipnames.TopicNameBlsToExecutionChange)))
	require.NotNil(t, gm.subscriptions.Get(composeTopic(pqDigest, gossipnames.TopicNameBeaconAttestation(15))))
	require.Nil(t, gm.subscriptions.Get(composeTopic(pqDigest, gossipnames.TopicNameBeaconAttestation(16))))
}
