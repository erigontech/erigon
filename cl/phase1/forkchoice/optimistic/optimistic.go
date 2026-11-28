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
	ValidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	// ValidateChain removes the block and its optimistic ancestors, and keeps the blocks of other forks.
	ValidateChain(blockRoot common.Hash)
	// PruneFinalized removes the blocks at or below the finalized slot that are not the finalized
	// block or its ancestors: they are on forks that can not become canonical anymore.
	PruneFinalized(finalizedRoot common.Hash, finalizedSlot uint64)
	InvalidateBlock(blockRoot common.Hash, block *cltypes.BeaconBlock) error
	IsOptimistic(root common.Hash) bool
}
