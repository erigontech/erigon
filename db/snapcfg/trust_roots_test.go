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

package snapcfg

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestResolveTrustRoots(t *testing.T) {
	// An operator's override wins over whatever the binary ships.
	spec, err := ResolveTrustRoots(networkname.Hoodi, "  02aabb  ")
	require.NoError(t, err)
	require.Equal(t, "02aabb", spec)

	// The chain's embedded root is the default.
	EmbeddedTrustRoots["unit-test-rooted-chain"] = "did:scid:vh:1:Root"
	t.Cleanup(func() { delete(EmbeddedTrustRoots, "unit-test-rooted-chain") })
	spec, err = ResolveTrustRoots("unit-test-rooted-chain", "")
	require.NoError(t, err)
	require.Equal(t, "did:scid:vh:1:Root", spec)

	// Nothing shipped and nothing passed is a configuration error: without a
	// root no credential verifies, so no entry is ever promoted.
	_, err = ResolveTrustRoots(networkname.Hoodi, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "snapshot.trust-roots")
}

// "any" used to turn credential checking off, which made the quorum
// sybil-open. An operator still carrying it in a launch script is told what
// happened rather than left to read "any is not a key".
func TestResolveTrustRoots_AnyIsGone(t *testing.T) {
	for _, spelling := range []string{"any", "ANY", " Any "} {
		_, err := ResolveTrustRoots(networkname.Hoodi, spelling)
		require.Error(t, err, spelling)
		require.Contains(t, err.Error(), "no longer")
	}
}

func TestTransitionIsAShippedChainWithNoRootYet(t *testing.T) {
	require.True(t, InTransition(networkname.Mainnet, TrustPostureAuto))
	require.False(t, InTransition(networkname.Mainnet, TrustPostureStrict), "the safety valve turns it off")
	require.False(t, InTransition("some-fork", TrustPostureAuto), "a chain no release ships a set for stays strict")

	EmbeddedTrustRoots["unit-test-rooted-chain"] = "did:scid:vh:1:Root"
	t.Cleanup(func() { delete(EmbeddedTrustRoots, "unit-test-rooted-chain") })
	require.False(t, InTransition("unit-test-rooted-chain", TrustPostureAuto), "a chain leaves it when its root ships")
}

func TestParseTrustPosture(t *testing.T) {
	for _, c := range []struct {
		in   string
		want TrustPosture
	}{{"", TrustPostureStrict}, {"auto", TrustPostureAuto}, {" Strict ", TrustPostureStrict}} {
		got, err := ParseTrustPosture(c.in)
		require.NoError(t, err, c.in)
		require.Equal(t, c.want, got, c.in)
	}
	_, err := ParseTrustPosture("loose")
	require.Error(t, err)
}

func TestPublicTrackersFollowTheTrustPosture(t *testing.T) {
	const fork = "unit-test-fork"
	for _, c := range []struct {
		mode, chain string
		posture     TrustPosture
		swarmAuth   bool
		withhold    bool
	}{
		{"auto", networkname.Mainnet, TrustPostureAuto, false, false},
		{"", networkname.Mainnet, TrustPostureAuto, false, false},
		{"auto", networkname.Mainnet, TrustPostureStrict, false, true},
		{"auto", fork, TrustPostureAuto, false, true},
		{"auto", networkname.Mainnet, TrustPostureStrict, true, true},
		{"trust", fork, TrustPostureAuto, false, false},
		{"off", networkname.Mainnet, TrustPostureAuto, false, true},
	} {
		withhold, err := WithholdPublicTrackers(c.mode, c.chain, c.posture, c.swarmAuth)
		require.NoError(t, err, "%+v", c)
		require.Equal(t, c.withhold, withhold, "%+v", c)
	}

	_, err := WithholdPublicTrackers("trust", networkname.Mainnet, TrustPostureStrict, true)
	require.Error(t, err, "trusting public trackers contradicts a closed swarm")
	_, err = WithholdPublicTrackers("maybe", networkname.Mainnet, TrustPostureAuto, false)
	require.Error(t, err)
}
