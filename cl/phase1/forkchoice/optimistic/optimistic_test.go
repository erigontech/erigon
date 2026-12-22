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
	// mock1 -> mock2 -> mock3_1
	// 	 			  -> mock3_2
	mockBlock1 = &cltypes.BeaconBlock{
		StateRoot:  common.Hash{1},
		ParentRoot: common.Hash{0},
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 1,
			},
		},
	}
	mockBlock2 = &cltypes.BeaconBlock{
		StateRoot:  common.Hash{2},
		ParentRoot: mockBlock1Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 2,
			},
		},
	}
	mockBlock3_1 = &cltypes.BeaconBlock{
		StateRoot:  common.Hash{3},
		ParentRoot: mockBlock2Root,
		Body: &cltypes.BeaconBody{
			ExecutionPayload: &cltypes.Eth1Block{
				BlockNumber: 3,
			},
		},
	}
	mockBlock3_2 = &cltypes.BeaconBlock{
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
		parent:     mockBlock1.ParentRoot,
		children:   []common.Hash{},
		optimistic: true,
	}, node)

	// Add a child block
	err = t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2)
	t.Require().NoError(err)
	// check connection between parent and child
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 2))
	node, ok = t.opStore.optimisticRoots.Load(mockBlock1Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		parent:     common.Hash{0},
		children:   []common.Hash{mockBlock2Root},
		optimistic: true,
	}, node)
	node, ok = t.opStore.optimisticRoots.Load(mockBlock2Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		parent:     mockBlock2.ParentRoot,
		children:   []common.Hash{},
		optimistic: true,
	}, node)
}

func (t *optimisticTestSuite) TestValidateChain() {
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
	t.opStore.ValidateChain(mockBlock4Root)
	// Check optimisticRoots table
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
	node, ok := t.opStore.optimisticRoots.Load(mockBlock3Root)
	t.Require().True(ok)
	t.Require().Equal(&opNode{
		parent:     mockBlock3_1.ParentRoot,
		children:   []common.Hash{},
		optimistic: true,
	}, node)
}

func (t *optimisticTestSuite) TestValidateChainKeepsRootsOfOtherForks() {
	// mock1 -> mock2 -> mock3_1
	//       -> side2
	side2Root := common.Hash{15}
	side2 := &cltypes.BeaconBlock{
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

	t.opStore.ValidateChain(mockBlock3Root)
	// side2 has a lower execution block number, but it is not an ancestor of mock3_1,
	// so its payload is still not validated.
	t.Require().True(t.opStore.IsOptimistic(side2Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
}

func (t *optimisticTestSuite) TestValidateChainPassesImportedBlocks() {
	// mock1 (optimistic) -> mock2 (imported, not optimistic) -> mock3_1 (VALID), plus mock3_2 (optimistic).
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.opStore.AddImportedBlock(mockBlock2Root, mockBlock2.ParentRoot)
	t.Require().False(t.opStore.IsOptimistic(mockBlock2Root))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock4Root, mockBlock3_2))
	t.opStore.AddImportedBlock(mockBlock3Root, mockBlock3_1.ParentRoot)

	t.opStore.ValidateChain(mockBlock3Root)
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock4Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
}

func (t *optimisticTestSuite) TestAddImportedBlock() {
	// Without a parent in the store, an imported block has no optimistic ancestor to link to.
	t.opStore.AddImportedBlock(mockBlock2Root, mockBlock2.ParentRoot)
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 0))

	// mock1 (optimistic) -> mock2 (imported, not optimistic) -> mock3_1 (optimistic)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.opStore.AddImportedBlock(mockBlock2Root, mockBlock2.ParentRoot)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, mockBlock3_1))
	t.Require().False(t.opStore.IsOptimistic(mockBlock2Root))
	t.opStore.InvalidateSubtree(mockBlock1Root)
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 0))

	// A later NOT_VALIDATED import of the same root makes it optimistic and keeps its children.
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.opStore.AddImportedBlock(mockBlock2Root, mockBlock2.ParentRoot)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, mockBlock3_1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2))
	t.Require().True(t.opStore.IsOptimistic(mockBlock2Root))
	t.opStore.InvalidateSubtree(mockBlock2Root)
	t.Require().False(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock1Root))
}

func (t *optimisticTestSuite) TestValidateChainRemovesLinksUnderValidatedBlocks() {
	// mock1 (optimistic) -> mock2 (imported, link) -> {17} (imported, link)
	//                                              -> 100 imported blocks, added after ValidateChain
	//                    -> side (imported, VALID)
	//                    -> mock3_1 (optimistic)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.opStore.AddImportedBlock(mockBlock2Root, mockBlock1Root)
	t.opStore.AddImportedBlock(common.Hash{17}, mockBlock2Root)
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock3Root, &cltypes.BeaconBlock{
		ParentRoot: mockBlock1Root,
		Body:       &cltypes.BeaconBody{ExecutionPayload: &cltypes.Eth1Block{BlockNumber: 2}},
	}))
	side := common.Hash{15}
	t.opStore.AddImportedBlock(side, mockBlock1Root)

	t.opStore.ValidateChain(side)
	parent := mockBlock2Root
	for i := range 100 {
		root := common.Hash{16, byte(i)}
		t.opStore.AddImportedBlock(root, parent)
		parent = root
	}
	t.Require().True(t.opStore.IsOptimistic(mockBlock3Root))
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 1))
}

func (t *optimisticTestSuite) TestAddImportedBlockLinksChildStoredBeforeParent() {
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.Require().False(t.opStore.AddImportedBlock(mockBlock2Root, mockBlock1Root))
	t.Require().False(t.opStore.AddImportedBlock(mockBlock2Root, mockBlock1Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock2Root))
	node, ok := t.opStore.optimisticRoots.Load(mockBlock1Root)
	t.Require().True(ok)
	t.Require().Equal([]common.Hash{mockBlock2Root}, node.(*opNode).children)
	t.Require().True(t.opStore.AddImportedBlock(common.Hash{17}, mockBlock2Root))
	t.Require().False(t.opStore.AddImportedBlock(common.Hash{18}, common.Hash{19}))

	t.opStore.InvalidateSubtree(mockBlock1Root)
	t.Require().True(checkSyncMapLength(&t.opStore.optimisticRoots, 0))
}

func (t *optimisticTestSuite) TestPruneRoots() {
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock1Root, mockBlock1))
	t.Require().NoError(t.opStore.AddOptimisticCandidate(mockBlock2Root, mockBlock2))
	t.opStore.PruneRoots(func(root common.Hash) bool { return root == mockBlock1Root })
	t.Require().False(t.opStore.IsOptimistic(mockBlock1Root))
	t.Require().True(t.opStore.IsOptimistic(mockBlock2Root))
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
