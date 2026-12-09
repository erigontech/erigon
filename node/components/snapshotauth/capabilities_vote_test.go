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

package snapshotauth

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Belief is a granted role (spec/lean/Archival/Voter.lean): a quorum
// denominator is the issuers the trust anchor granted, not the issuers a node
// happens to have met. Advertising is the offer and must not carry the vote,
// which is the same separation as offer_does_not_confer_quorum one step out -
// there, the offer is refused; here, it cannot even enter the population.
func TestVoteIsRecognisedAndDistinctFromAdvertise(t *testing.T) {
	t.Parallel()

	got, err := ParseCapabilities(string(CapVote))
	require.NoError(t, err)
	require.Equal(t, []string{string(CapVote)}, got)

	require.Contains(t, AllCapabilities, CapVote)
	require.NoError(t, validateCapability(string(CapVote)))

	require.NotEqual(t, CapAdvertise, CapVote, "advertising a manifest must not confer a vote on it")

	t.Run("granting snapshot:advertise does not grant snapshot:vote", func(t *testing.T) {
		caps, err := ParseCapabilities(string(CapAdvertise))
		require.NoError(t, err)
		require.NotContains(t, caps, string(CapVote))
	})

	t.Run("a typo is still rejected", func(t *testing.T) {
		_, err := ParseCapabilities("snapshot:vot")
		require.Error(t, err)
	})
}
