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

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

type optimisticStoreImpl struct {
	opMutex         sync.RWMutex
	optimisticRoots sync.Map //map[common.Hash]*opNode
}

func NewOptimisticStore() OptimisticStore {
	return &optimisticStoreImpl{}
}

type opNode struct {
	execBlockNum uint64
	slot         uint64
	parent       common.Hash
	children     []common.Hash
}

func (impl *optimisticStoreImpl) AddOptimisticCandidate(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	if block.Body.ExecutionPayload == nil || *block.Body.ExecutionPayload == (cltypes.Eth1Block{}) {
		return nil
	}

	root := blockRoot
	parentRoot := block.ParentRoot
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()

	if _, ok := impl.optimisticRoots.Load(root); ok {
		// block already optimistically imported
		return nil
	}
	blockNode := &opNode{
		execBlockNum: block.Body.ExecutionPayload.BlockNumber,
		slot:         block.Slot,
		parent:       parentRoot,
		children:     []common.Hash{},
	}
	impl.optimisticRoots.Store(root, blockNode)

	// check if parent is already in the store
	// if _, ok := impl.optimisticRoots[parentRoot]; ok {
	// 	impl.optimisticRoots[parentRoot].children = append(impl.optimisticRoots[parentRoot].children, root)
	// }
	if parent, ok := impl.optimisticRoots.Load(parentRoot); ok {
		parent.(*opNode).children = append(parent.(*opNode).children, root)
		impl.optimisticRoots.Store(parentRoot, parent)
	}
	return nil
}

func (impl *optimisticStoreImpl) ValidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	// When a block transitions from NOT_VALIDATED -> VALID, all ancestors of the block MUST also transition
	// from NOT_VALIDATED -> VALID. Such a block and any previously NOT_VALIDATED ancestors are no longer considered "optimistically imported".
	if block.Body.ExecutionPayload == nil || *block.Body.ExecutionPayload == (cltypes.Eth1Block{}) {
		return nil
	}
	impl.ValidateChain(blockRoot)
	return nil
}

func (impl *optimisticStoreImpl) ValidateChain(blockRoot common.Hash) {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	impl.validateChainLocked(blockRoot)
}

func (impl *optimisticStoreImpl) validateChainLocked(blockRoot common.Hash) {
	for root := blockRoot; ; {
		node, ok := impl.optimisticRoots.LoadAndDelete(root)
		if !ok {
			return
		}
		root = node.(*opNode).parent
	}
}

func (impl *optimisticStoreImpl) PruneFinalized(finalizedRoot common.Hash, finalizedSlot uint64) {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	keep := map[common.Hash]struct{}{}
	for root := finalizedRoot; ; {
		node, ok := impl.optimisticRoots.Load(root)
		if !ok {
			break
		}
		keep[root] = struct{}{}
		root = node.(*opNode).parent
	}
	impl.optimisticRoots.Range(func(root, node any) bool {
		if _, ok := keep[root.(common.Hash)]; !ok && node.(*opNode).slot <= finalizedSlot {
			impl.optimisticRoots.Delete(root)
		}
		return true
	})
}

func (impl *optimisticStoreImpl) InvalidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	// When a block transitions from NOT_VALIDATED -> INVALIDATED, all descendants of the block MUST also transition
	// from NOT_VALIDATED -> INVALIDATED.
	if block.Body.ExecutionPayload == nil || *block.Body.ExecutionPayload == (cltypes.Eth1Block{}) {
		return nil
	}
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	// start from the block to be invalidated, and remove all its descendants
	toRemoves := []common.Hash{blockRoot}
	for len(toRemoves) > 0 {
		curRoot := toRemoves[0]
		toRemoves = toRemoves[1:]
		if node, ok := impl.optimisticRoots.Load(curRoot); ok {
			// remove the invalidated block from the store
			impl.optimisticRoots.Delete(curRoot)
			toRemoves = append(toRemoves, node.(*opNode).children...)
		}
	}
	return nil
}

func (impl *optimisticStoreImpl) IsOptimistic(root common.Hash) bool {
	if root == (common.Hash{}) {
		return false
	}
	if _, ok := impl.optimisticRoots.Load(root); ok {
		return true
	}
	return false
}
