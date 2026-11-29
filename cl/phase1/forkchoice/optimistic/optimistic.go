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

// ParentLookup returns the parent root and the slot of a block that the fork graph holds.
type ParentLookup func(blockRoot common.Hash) (parentRoot common.Hash, slot uint64, ok bool)

type OptimisticStore interface {
	AddOptimisticCandidate(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	// ValidateBlock removes a VALID block and its optimistic ancestors, also when the block itself is not in the store.
	ValidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock, parentOf ParentLookup)
	// ValidateChain removes the block and its optimistic ancestors, and keeps the blocks of other forks. parentOf
	// lets the walk pass ancestors that are not in the store because they were VALID when imported.
	ValidateChain(blockRoot common.Hash, parentOf ParentLookup)
	// PruneFinalized removes the blocks at or below finalizedSlot that the ancestor walk from finalizedRoot
	// does not reach. A block of another fork above finalizedSlot stays until a later finalized slot passes it.
	PruneFinalized(finalizedRoot common.Hash, finalizedSlot uint64, parentOf ParentLookup)
	InvalidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	IsOptimistic(root common.Hash) bool
}
