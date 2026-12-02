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

// Two forks of one parent are refused here, which is not where that limit
// really lives: the sibling's spec cannot be resolved from a datadir that
// carries one chain.json, so the lookup fails before this is ever consulted.
func TestTransitionCut_SiblingsRefusedForNow(t *testing.T) {
	_, err := transitionCut(cfg("fork-a", "hoodi", 900), cfg("fork-b", "hoodi", 1500))
	require.Error(t, err)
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
