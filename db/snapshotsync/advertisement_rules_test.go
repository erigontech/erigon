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

package snapshotsync

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The case the old intersection rule got wrong: a master publisher and an
// archive publisher carry complementary ranges, so each is silent about
// half the other's files. Silence is not disagreement.
func TestAgreed_SilentPeerDoesNotVeto(t *testing.T) {
	require.True(t, Agreed([]Claim{{Peer: "archive", Hash: "h1"}}),
		"one advertiser and one silent peer still agree")
}

func TestAgreed_DivergentHashRejects(t *testing.T) {
	require.False(t, Agreed([]Claim{
		{Peer: "a", Hash: "h1"},
		{Peer: "b", Hash: "h2"},
	}))
}

func TestAgreed_NobodyServesIt(t *testing.T) {
	require.False(t, Agreed(nil), "a file no peer carries is not fetchable")
}

func TestAgreed_EmptyHashRejects(t *testing.T) {
	require.False(t, Agreed([]Claim{{Peer: "a", Hash: ""}}),
		"an advertisement with no hash cannot be verified against the bytes")
}

func TestAgreed_ManyAdvertisersOneDivergent(t *testing.T) {
	require.False(t, Agreed([]Claim{
		{Peer: "a", Hash: "h1"},
		{Peer: "b", Hash: "h1"},
		{Peer: "c", Hash: "h9"},
	}))
}

func TestAdvertisers_NamesThePeersCarryingIt(t *testing.T) {
	require.Equal(t, []string{"a", "b"}, Advertisers([]Claim{
		{Peer: "a", Hash: "h1"},
		{Peer: "b", Hash: "h1"},
	}))
	require.Nil(t, Advertisers(nil))
}
