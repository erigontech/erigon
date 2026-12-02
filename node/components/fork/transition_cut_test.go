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

package fork

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
)

func cfg(name, parent string, cut uint64) *chain.Config {
	return &chain.Config{ChainName: name, Parent: parent, CutBlock: cut}
}

// Descending onto a fork unwinds to where that fork left its parent.
func TestTransitionCut_ParentToChild(t *testing.T) {
	got, err := transitionCut(cfg("hoodi", "", 0), cfg("fork-a", "hoodi", 900))
	require.NoError(t, err)
	require.Equal(t, uint64(900), got)
}

// Returning to the parent discards what the fork built after its own cut.
func TestTransitionCut_ChildToParent(t *testing.T) {
	got, err := transitionCut(cfg("fork-a", "hoodi", 900), cfg("hoodi", "", 0))
	require.NoError(t, err)
	require.Equal(t, uint64(900), got)
}

// Moving between two forks of one parent has to satisfy both ends at once:
// everything the current fork built after its cut must go, and the node must
// already be at or below where the target fork left the parent. The deeper of
// the two cuts is the only point that is true of, and going there directly is
// one unwind rather than a round trip through the parent.
func TestTransitionCut_BetweenSiblings(t *testing.T) {
	for _, tc := range []struct {
		name           string
		fromCut, toCut uint64
		want           uint64
	}{
		{"target cut is shallower", 900, 1500, 900},
		{"target cut is deeper", 1500, 900, 900},
		{"same cut", 900, 900, 900},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := transitionCut(cfg("fork-a", "hoodi", tc.fromCut), cfg("fork-b", "hoodi", tc.toCut))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// Two forks of different parents share no point to unwind to, so there is no
// single transition between them.
func TestTransitionCut_UnrelatedForksRefused(t *testing.T) {
	_, err := transitionCut(cfg("fork-a", "hoodi", 900), cfg("fork-b", "sepolia", 900))
	require.Error(t, err)
}

func TestTransitionCut_UnrelatedChainsRefused(t *testing.T) {
	_, err := transitionCut(cfg("hoodi", "", 0), cfg("sepolia", "", 0))
	require.Error(t, err)
}

// Two root chains both have an empty parent, which is not a sibling
// relationship — it is two chains with nothing in common.
func TestTransitionCut_TwoRootChainsAreNotSiblings(t *testing.T) {
	_, err := transitionCut(cfg("hoodi", "", 0), cfg("sepolia", "", 0))
	require.Error(t, err)
}

// A cut of zero names no fork point, so there is nothing to unwind to.
func TestTransitionCut_ZeroCutRefused(t *testing.T) {
	_, err := transitionCut(cfg("hoodi", "", 0), cfg("fork-a", "hoodi", 0))
	require.Error(t, err)
}
