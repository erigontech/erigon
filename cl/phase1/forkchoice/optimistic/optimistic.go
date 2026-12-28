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
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

type OptimisticStore interface {
	AddOptimisticCandidate(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	// AddImportedBlock records an imported block that is not optimistic while its parent is in the store, so
	// that ValidateChain from a VALID descendant reaches the optimistic ancestors. It does nothing otherwise.
	// It reports whether the block is new in the store.
	AddImportedBlock(blockRoot, parentRoot common.Hash) bool
	// ValidateChain removes a VALID block, its ancestors and the link nodes under them from the store, and keeps
	// the optimistic blocks of other forks.
	// The walk stops at the first block that is not in the store.
	ValidateChain(blockRoot common.Hash)
	InvalidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	InvalidateSubtree(blockRoot common.Hash)
	IsOptimistic(root common.Hash) bool
	// PruneRoots removes the blocks for which drop returns true.
	PruneRoots(drop func(root common.Hash) bool)
}
