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

package forkchoice

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common"
)

func TestProposerLookaheadIsServedPerBlock(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	slotsPerEpoch := anchor.BeaconConfig().SlotsPerEpoch
	require.Equal(t, blocks[0].Block.Slot/slotsPerEpoch, blocks[1].Block.Slot/slotsPerEpoch)

	want := make(map[common.Hash]solid.Uint64VectorSSZ)
	for i, block := range blocks[:2] {
		storeTimeMs := slotStartTimeMs(store, block.Block.Slot)
		store.OnTick(storeTimeMs)
		blockRoot := mustRoot(t, block)

		func() {
			store.mu.Lock()
			defer store.mu.Unlock()
			postState, status, err := store.forkGraph.AddChainSegment(block, true)
			require.NoError(t, err)
			require.Equal(t, fork_graph.Success, status)
			prepared := preparePostState(postState, block.Block)
			prepared.proposerLookahead.Set(0, uint64(i)+1)
			want[blockRoot] = prepared.proposerLookahead
			_, err = store.applyBlockImportLocked(block.Block, blockRoot, common.Hash{}, storeTimeMs, postState, prepared)
			require.NoError(t, err)
		}()
	}

	for blockRoot, lookahead := range want {
		got, ok := store.GetProposerLookahead(blockRoot)
		require.True(t, ok)
		require.Equal(t, lookahead.Bytes(), got.Bytes())
	}
}

func TestUnchangedProposerLookaheadIsSharedWithTheParent(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	for _, block := range blocks[:2] {
		store.OnTick(slotStartTimeMs(store, block.Block.Slot))
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
	}

	parent, ok := store.GetProposerLookahead(blocks[1].Block.ParentRoot)
	require.True(t, ok)
	child, ok := store.GetProposerLookahead(mustRoot(t, blocks[1]))
	require.True(t, ok)
	require.Same(t, parent, child)
}

func TestProposerLookaheadIsServedForTheAnchor(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	lookahead := solid.NewUint64VectorSSZ(anchor.ProposerLookahead().Length())
	lookahead.Set(0, 7)
	anchor.SetProposerLookahead(lookahead)
	anchorRoot, err := anchor.BlockRoot()
	require.NoError(t, err)
	got, ok := newBlockTestStore(t, anchor).GetProposerLookahead(anchorRoot)
	require.True(t, ok)
	require.Equal(t, lookahead.Bytes(), got.Bytes())
}

func TestProposerLookaheadIsNotServedForAnAnchorPastTheEpochOfItsBlock(t *testing.T) {
	anchor := tests.GetGloasFixture("attestation", false, 0).PreState
	slotsPerEpoch := anchor.BeaconConfig().SlotsPerEpoch
	require.Greater(t, anchor.Slot()/slotsPerEpoch, anchor.LatestBlockHeader().Slot/slotsPerEpoch)
	anchorRoot, err := anchor.BlockRoot()
	require.NoError(t, err)
	_, ok := newBlockTestStore(t, anchor).GetProposerLookahead(anchorRoot)
	require.False(t, ok)
}
