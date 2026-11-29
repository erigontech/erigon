// Copyright 2024 The Erigon Authors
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

package optimistic

import (
	"sync"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/suite"
)

var (
	mockBlock1Root = common.Hash{11}
	mockBlock2Root = common.Hash{12}
	mockBlock3Root = common.Hash{13}
	mockBlock4Root = common.Hash{14}

	// Mock blocks for testing
	// mock1 (slot 1) -> mock2 (slot 2) -> mock3_1 (slot 3)
	//                                  -> mock3_2 (slot 3)
	mockBlock1 = &cltypes.BeaconBlock{
		Slot:       1,
		StateRoot:  common.Hash{1},
		ParentRoot: common.Hash{0},
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 1,
			},
		},
	}
	mockBlock2 = &cltypes.BeaconBlock{
		Slot:       2,
		StateRoot:  common.Hash{2},
		ParentRoot: mockBlock1Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 2,
			},
		},
	}
	mockBlock3_1 = &cltypes.BeaconBlock{
		Slot:       3,
		StateRoot:  common.Hash{3},
		ParentRoot: mockBlock2Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 3,
			},
		},
	}
	mockBlock3_2 = &cltypes.BeaconBlock{
		Slot:       3,
		StateRoot:  common.Hash{4},
		ParentRoot: mockBlock2Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 3,
			},
		},
	}
)

type optimisticTestSuite struct {
	suite.Suite
	opStore *optimisticStoreImpl
}

func (t *optimisticTestSuite) SetupTest() {
	t.opStore = NewOptimisticStore().(*optimisticStoreImpl)
}

func (t *optimisticTestSuite) TearDownTest() {
}

func mockGraph() map[common.Hash]*cltypes.BeaconBlock {
	return map[common.Hash]*cltypes.BeaconBlock{mockBlock1Root: mockBlock1, mockBlock2Root: mockBlock2, mockBlock3Root: mockBlock3_1, mockBlock4Root: mockBlock3_2}
}

func graphParentOf(graph map[common.Hash]*cltypes.BeaconBlock) ParentLookup {
	return func(root common.Hash) (common.Hash, uint64, bool) {
		block, ok := graph[root]
		if !ok {
			return common.Hash{}, 0, false
		}
		return block.ParentRoot, block.Slot, true
	}
}

func checkSyncMapLength(m *sync.Map, length int) bool {
	l := 0
	m.Range(func(_, _ any) bool {
		l++
		return true
	})
	return l == length
}

func (t *optimisticTestSuite) TestAddOptimisticCandidate() {
	// Add an optimistic candidate
	err := t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1)
	t.Require().NoError(err)
	// Add the same optimistic candidate again, expect nothing to happen
	err = t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1)
	t.Require().NoError(err)
	// Check optimisticRoots table
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
	node, ok := t.opStore.optimisticRoots.Load(mockBlock1Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		slot:     mockBlock1.Slot,
		parent:   mockBlock1.ParentRoot,
		children: []common.Hash{},
	}, node)

	// Add a child block
	err = t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2)
	t.Require().NoError(err)
	// check connection between parent and child
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 2))
	node, ok = t.opStore.optimisticRoots.Load(mockBlock1Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		slot:     mockBlock1.Slot,
		parent:   common.Hash{0},
		children: []common.Hash{mockBlock2Root},
	}, node)
	node, ok = t.opStore.optimisticRoots.Load(mockBlock2Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		slot:     mockBlock2.Slot,
		parent:   mockBlock2.ParentRoot,
		children: []common.Hash{},
	}, node)
}

func (t *optimisticTestSuite) TestValidateBlock() {
	for _, blockWithRoot := range []struct {
		root  common.Hash
		block *cltypes.BeaconBlock
	}{
		{root: mockBlock1Root, block: mockBlock1},
		{root: mockBlock2Root, block: mockBlock2},
		{root: mockBlock3Root, block: mockBlock3_1},
		{root: mockBlock4Root, block: mockBlock3_2},
	} {
		err := t.opStore.AddOptimisticCandidate(blockWithRoot.root, blockWithRoot.block)
		t.Require().NoError(err)
	}

	// Validate the last block
	t.opStore.ValidateBlock(mockBlock4Root, mockBlock3_2, graphParentOf(mockGraph()))
	// Check optimisticRoots table
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
	node, ok := t.opStore.optimisticRoots.Load(mockBlock3Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		slot:     mockBlock3_1.Slot,
		parent:   mockBlock3_1.ParentRoot,
		children: []common.Hash{},
	}, node)
}

func (t *optimisticTestSuite) TestValidateBlockKeepsLowerNumberedRootsOfOtherForks() {
	// mock1 -> mock2 -> mock3_1
	//       -> side2
	side2Root := common.Hash{15}
	side2 := &cltypes.BeaconBlock{
		Slot:       2,
		StateRoot:  common.Hash{5},
		ParentRoot: mockBlock1Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 2,
			},
		},
	}
	for _, blockWithRoot := range []struct {
		root  common.Hash
		block *cltypes.BeaconBlock
	}{
		{root: mockBlock1Root, block: mockBlock1},
		{root: mockBlock2Root, block: mockBlock2},
		{root: mockBlock3Root, block: mockBlock3_1},
		{root: side2Root, block: side2},
	} {
		t.Require().NoError(t.opStore.AddOptimisticCandidate(blockWithRoot.root, blockWithRoot.block))
	}

	t.opStore.ValidateBlock(mockBlock3Root, mockBlock3_1, graphParentOf(mockGraph()))
	// side2 has a lower execution block number, but it is not an ancestor of mock3_1,
	// so its payload is still not validated.
	t.Require().True(t.opStore.IsOptimistic(side2Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock2Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
}

func (t *optimisticTestSuite) TestPruneFinalizedDropsOtherForks() {
	for _, blockWithRoot := range []struct {
		root  common.Hash
		block *cltypes.BeaconBlock
	}{
		{root: mockBlock1Root, block: mockBlock1},
		{root: mockBlock2Root, block: mockBlock2},
		{root: mockBlock3Root, block: mockBlock3_1},
		{root: mockBlock4Root, block: mockBlock3_2},
	} {
		t.Require().NoError(t.opStore.AddOptimisticCandidate(blockWithRoot.root, blockWithRoot.block))
	}

	// Finalizing mock3_1 keeps it and its ancestors, and drops mock3_2 at the finalized slot.
	t.opStore.PruneFinalized(mockBlock3Root, 3, graphParentOf(mockGraph()))
	t.Require().True(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock2Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock4Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 3))
}

func (t *optimisticTestSuite) TestValidateBlockNotInStoreValidatesAncestors() {
	// mock1 -> mock2 -> mock3_1, where mock3_1 is VALID on its first newPayload and so never added.
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2))
	t.opStore.ValidateBlock(mockBlock3Root, mockBlock3_1, graphParentOf(mockGraph()))
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock2Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 0))

	// Finalizing mock2 afterwards does not bring it back.
	t.opStore.PruneFinalized(mockBlock2Root, 2, graphParentOf(mockGraph()))
	t.Require().False(t.opStore.IsOptimistic(mockBlock2Root))
}

func (t *optimisticTestSuite) TestValidateChainAfterValidBlockNotInStore() {
	// mock1 (optimistic) -> mock2 (VALID on its first newPayload) -> mock3_1 (optimistic)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.opStore.ValidateBlock(mockBlock2Root, mockBlock2, graphParentOf(mockGraph()))
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, mockBlock3_1))
	t.opStore.ValidateChain(mockBlock3Root, graphParentOf(mockGraph()))
	t.Require().False(t.opStore.IsOptimistic(mockBlock3Root))
}

func (t *optimisticTestSuite) TestValidateChainPassesBlocksNotInStore() {
	// mock1 (optimistic) -> mock2 (never in the store) -> mock3_1 (optimistic), plus mock3_2 on another fork.
	// mock2 was never validated through the store, so only parentOf connects mock3_1 to mock1.
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, mockBlock3_1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock4Root, mockBlock3_2))
	// The parent of mock1 is at slot 0 and has a parent itself.
	genesis := &cltypes.BeaconBlock{ParentRoot: common.Hash{99}}
	graph := mockGraph()
	graph[mockBlock1.ParentRoot] = genesis
	var lookups []common.Hash
	parentOf := func(root common.Hash) (common.Hash, uint64, bool) {
		lookups = append(lookups, root)
		return graphParentOf(graph)(root)
	}
	t.opStore.ValidateChain(mockBlock3Root, parentOf)
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock4Root))
	// The walk passes mock2, and stops at the parent of mock1: it is at or below the lowest slot of the store.
	t.Require().Equal([]common.Hash{mockBlock2Root, mockBlock1.ParentRoot}, lookups)
}

func (t *optimisticTestSuite) TestPruneFinalizedKeepsAncestorsPastBlocksNotInStore() {
	// mock1 (optimistic) -> mock2 (imported without newPayload, not in the store) -> mock3_1 (optimistic, finalized)
	//                                                                             -> mock3_2 (optimistic)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, mockBlock3_1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock4Root, mockBlock3_2))
	parentOf := graphParentOf(mockGraph())

	t.opStore.PruneFinalized(mockBlock3Root, 3, parentOf)
	t.Require().True(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().False(t.opStore.IsOptimistic(mockBlock4Root))
}

func (t *optimisticTestSuite) TestInvalidateBlock() {
	for _, blockWithRoot := range []struct {
		root  common.Hash
		block *cltypes.BeaconBlock
	}{
		{root: mockBlock1Root, block: mockBlock1},
		{root: mockBlock2Root, block: mockBlock2},
		{root: mockBlock3Root, block: mockBlock3_1},
		{root: mockBlock4Root, block: mockBlock3_2},
	} {
		err := t.opStore.AddOptimisticCandidate(blockWithRoot.root, blockWithRoot.block)
		t.Require().NoError(err)
	}

	// Invalidate the first block
	err := t.opStore.InvalidateBlock(mockBlock1Root, mockBlock1)
	t.Require().NoError(err)
	// Check optimisticRoots table
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 0))
}

func TestOptimistic(t *testing.T) {
	suite.Run(t, new(optimisticTestSuite))
}
