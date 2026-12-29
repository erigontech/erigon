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
	"slices"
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

// opNode is a block in the store. A node that is not optimistic links an imported block to its
// parent in the store, so that a walk from a VALID descendant reaches the optimistic ancestors.
type opNode struct {
	parent     common.Hash
	children   []common.Hash
	optimistic bool
}

func (impl *optimisticStoreImpl) AddOptimisticCandidate(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	if block.Body.ExecutionPayload == nil || *block.Body.ExecutionPayload == (cltypes.Eth1Block{}) {
		return nil
	}
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	impl.addLocked(blockRoot, block.ParentRoot, true)
	return nil
}

func (impl *optimisticStoreImpl) AddImportedBlock(blockRoot, parentRoot common.Hash) bool {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	if _, ok := impl.optimisticRoots.Load(parentRoot); !ok {
		return false
	}
	return impl.addLocked(blockRoot, parentRoot, false)
}

// addLocked reports whether the root is new in the store.
func (impl *optimisticStoreImpl) addLocked(root, parentRoot common.Hash, optimistic bool) bool {
	existing, ok := impl.optimisticRoots.Load(root)
	if !ok {
		impl.optimisticRoots.Store(root, &opNode{parent: parentRoot, children: []common.Hash{}, optimistic: optimistic})
	} else if node := existing.(*opNode); optimistic && !node.optimistic {
		// IsOptimistic reads nodes without opMutex, so store a new node instead of changing it.
		impl.optimisticRoots.Store(root, &opNode{parent: node.parent, children: node.children, optimistic: true})
	}
	// A parent can enter the store after its child.
	if parent, found := impl.optimisticRoots.Load(parentRoot); found {
		if node := parent.(*opNode); !slices.Contains(node.children, root) {
			node.children = append(node.children, root)
		}
	}
	return !ok
}

func (impl *optimisticStoreImpl) ValidateChain(blockRoot common.Hash) {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	for root := blockRoot; ; {
		node, ok := impl.optimisticRoots.LoadAndDelete(root)
		if !ok {
			return
		}
		impl.removeLinksLocked(node.(*opNode).children)
		root = node.(*opNode).parent
	}
}

// removeLinksLocked removes the link nodes under a validated block, as no optimistic ancestor is left for them to reach.
func (impl *optimisticStoreImpl) removeLinksLocked(children []common.Hash) {
	for roots := slices.Clone(children); len(roots) > 0; roots = roots[1:] {
		if node, ok := impl.optimisticRoots.Load(roots[0]); ok && !node.(*opNode).optimistic {
			impl.optimisticRoots.Delete(roots[0])
			roots = append(roots, node.(*opNode).children...)
		}
	}
}

func (impl *optimisticStoreImpl) PruneRoots(drop func(root common.Hash) bool) {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	impl.optimisticRoots.Range(func(root, _ any) bool {
		if drop(root.(common.Hash)) {
			impl.optimisticRoots.Delete(root)
		}
		return true
	})
}

func (impl *optimisticStoreImpl) InvalidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error {
	if block.Body.ExecutionPayload == nil || *block.Body.ExecutionPayload == (cltypes.Eth1Block{}) {
		return nil
	}
	impl.InvalidateSubtree(blockRoot)
	return nil
}

// InvalidateSubtree removes the block and its descendants in the store.
func (impl *optimisticStoreImpl) InvalidateSubtree(blockRoot common.Hash) {
	impl.opMutex.Lock()
	defer impl.opMutex.Unlock()
	toRemoves := []common.Hash{blockRoot}
	for len(toRemoves) > 0 {
		curRoot := toRemoves[0]
		toRemoves = toRemoves[1:]
		if node, ok := impl.optimisticRoots.LoadAndDelete(curRoot); ok {
			toRemoves = append(toRemoves, node.(*opNode).children...)
		}
	}
}

func (impl *optimisticStoreImpl) IsOptimistic(root common.Hash) bool {
	if root == (common.Hash{}) {
		return false
	}
	node, ok := impl.optimisticRoots.Load(root)
	return ok && node.(*opNode).optimistic
}
