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

package sentinel

import (
	"fmt"
	"testing"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func forkSubnetSentinel(t *testing.T, local host.Host, version clparams.StateVersion, subnet0Peers int) *Sentinel {
	t.Helper()
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	beaconConfig.AltairForkEpoch, beaconConfig.BellatrixForkEpoch, beaconConfig.CapellaForkEpoch = 0, 0, 0
	beaconConfig.DenebForkEpoch, beaconConfig.ElectraForkEpoch, beaconConfig.FuluForkEpoch = 0, 0, 0
	beaconConfig.GloasForkEpoch, beaconConfig.HezeForkEpoch = 0, 0
	if version >= clparams.IzarVersion {
		beaconConfig.IzarForkEpoch = 0
	}
	beaconConfig.BlobSchedule = nil
	beaconConfig.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)
	digest, err := clock.CurrentForkDigest()
	require.NoError(t, err)

	s := testSentinel(t, local)
	s.cfg.NetworkConfig = networkConfig
	s.ethClock = clock
	ps, err := pubsub.NewGossipSub(t.Context(), local)
	require.NoError(t, err)
	s.p2p = stubP2P{host: local, ps: ps}

	topicName := fmt.Sprintf("/eth2/%x/%s/%s", digest, gossip.TopicNameBeaconAttestation(0), gossip.SSZSnappyCodec)
	for range subnet0Peers {
		remote := newListeningHost(t)
		remotePS, err := pubsub.NewGossipSub(t.Context(), remote)
		require.NoError(t, err)
		topic, err := remotePS.Join(topicName)
		require.NoError(t, err)
		_, err = topic.Subscribe()
		require.NoError(t, err)
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
	}
	require.Eventually(t, func() bool {
		return len(ps.ListPeers(topicName)) == subnet0Peers
	}, 5*time.Second, 10*time.Millisecond)
	return s
}

func TestSubnetSearchCoversTheSubnetsOfTheFork(t *testing.T) {
	hezeSearch := func(subnet0Wanted int) []subnetSearchState {
		var want []subnetSearchState
		for i := 1; i < attestationSubnetCount; i++ {
			want = append(want, subnetSearchState{idx: i, wanted: minimumPeersPerSubnet})
		}
		if subnet0Wanted > 0 {
			want = append(want, subnetSearchState{idx: 0, wanted: subnet0Wanted})
		}
		return want
	}
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
		peers   int
		want    []subnetSearchState
	}{
		{"izar below the watermark", clparams.IzarVersion, 1, []subnetSearchState{{idx: 0, wanted: minimumPeersPerSubnet - 1}}},
		{"izar at the watermark", clparams.IzarVersion, minimumPeersPerSubnet, nil},
		{"heze below the watermark", clparams.HezeVersion, 1, hezeSearch(minimumPeersPerSubnet - 1)},
		{"heze at the watermark", clparams.HezeVersion, minimumPeersPerSubnet, hezeSearch(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := forkSubnetSentinel(t, newListeningHost(t), tc.version, tc.peers)

			require.ElementsMatch(t, tc.want, underservedSubnets(s.getSubnetCoverage()))
		})
	}
}

func TestSubnetCoverageStopsAtTheWidthOfAttnets(t *testing.T) {
	s := forkSubnetSentinel(t, newListeningHost(t), clparams.HezeVersion, 0)
	s.cfg.NetworkConfig.AttestationSubnetCount = attestationSubnetCount + 1

	require.Len(t, s.getSubnetCoverage(), attestationSubnetCount)
}

func TestPeerWithOnlySubnet5IsAdmittedAtInboundCapOnlyWhereSubnet5Exists(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
		want    bool
	}{
		{"izar", clparams.IzarVersion, false},
		{"heze", clparams.HezeVersion, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := newListeningHost(t)
			s := forkSubnetSentinel(t, local, tc.version, minimumPeersPerSubnet)
			s.cfg.MaxPeerCount = 1
			helper := connectInbound(t, local)
			attnets := bitfield.NewBitvector64()
			attnets.SetBitAt(5, true)
			storeAttnetsENR(t, s, helper.ID(), attnets)

			kept := s.handleNewConnection(helper.ID(), network.DirInbound, nil, func() (bool, error) { return true, nil })

			require.Equal(t, tc.want, kept)
		})
	}
}
