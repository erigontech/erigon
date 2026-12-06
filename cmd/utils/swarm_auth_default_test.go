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

package utils

import (
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestSwarmAuthFor_AForkIsPrivateUnlessTheOperatorSaysOtherwise(t *testing.T) {
	require.True(t, swarmAuthFor(g.None[bool](), true))
	require.False(t, swarmAuthFor(g.Some(false), true))
}

func TestSwarmAuthFor_ARootChainIsPublicUnlessTheOperatorClosesIt(t *testing.T) {
	require.False(t, swarmAuthFor(g.None[bool](), false))
	require.True(t, swarmAuthFor(g.Some(true), false))
}

func TestTheTrustPostureIsStrictUnlessAskedForAuto(t *testing.T) {
	p, err := trustPostureFor(SnapshotTrust.Value, false)
	require.NoError(t, err)
	require.Equal(t, snapcfg.TrustPostureStrict, p)
}

func TestSwarmAuthForcesTheStrictTrustPosture(t *testing.T) {
	p, err := trustPostureFor("auto", false)
	require.NoError(t, err)
	require.Equal(t, snapcfg.TrustPostureAuto, p)

	p, err = trustPostureFor("auto", true)
	require.NoError(t, err)
	require.Equal(t, snapcfg.TrustPostureStrict, p, "a closed swarm admits nobody unproven")

	_, err = trustPostureFor("loose", false)
	require.Error(t, err)
}

func TestPublicTrackersFollowTheTrustPosture(t *testing.T) {
	const fork = "unit-test-fork"
	for _, c := range []struct {
		mode, chain string
		posture     snapcfg.TrustPosture
		swarmAuth   bool
		withhold    bool
	}{
		{"auto", networkname.Mainnet, snapcfg.TrustPostureAuto, false, false},
		{"", networkname.Mainnet, snapcfg.TrustPostureAuto, false, false},
		{"auto", networkname.Mainnet, snapcfg.TrustPostureStrict, false, true},
		{"auto", fork, snapcfg.TrustPostureAuto, false, true},
		{"auto", networkname.Mainnet, snapcfg.TrustPostureStrict, true, true},
		{"trust", fork, snapcfg.TrustPostureAuto, false, false},
		{"off", networkname.Mainnet, snapcfg.TrustPostureAuto, false, true},
	} {
		withhold, err := withholdPublicTrackers(c.mode, c.chain, c.posture, c.swarmAuth)
		require.NoError(t, err, "%+v", c)
		require.Equal(t, c.withhold, withhold, "%+v", c)
	}

	_, err := withholdPublicTrackers("trust", networkname.Mainnet, snapcfg.TrustPostureStrict, true)
	require.Error(t, err, "trusting public trackers contradicts a closed swarm")
	_, err = withholdPublicTrackers("maybe", networkname.Mainnet, snapcfg.TrustPostureAuto, false)
	require.Error(t, err)
}
