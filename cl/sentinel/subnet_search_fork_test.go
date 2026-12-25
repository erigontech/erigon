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
	"testing"

	"github.com/OffchainLabs/go-bitfield"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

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
			s, _ := subnet0Sentinel(t, newListeningHost(t), tc.version, tc.peers, nil)

			require.ElementsMatch(t, tc.want, underservedSubnets(s.getSubnetCoverage()))
		})
	}
}

func TestSubnetCoverageStopsAtTheWidthOfAttnets(t *testing.T) {
	s := idleTestSentinel(t, newListeningHost(t), clparams.HezeVersion, nil)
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
			s, _ := subnet0Sentinel(t, local, tc.version, minimumPeersPerSubnet, nil)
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
