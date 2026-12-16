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

package composer

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/internal/stateless"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

// ErrFailedEffect refuses a Sync block one of whose effects failed.
var ErrFailedEffect = errors.New("a Sync block effect failed")

// Candidates returns the hashes of the siblings of sync, a Sync block, that
// carry its first n transactions for n 0 and each of ends: the blocks a
// batch's entries settle, from the empty Sync block to the effect of each
// prefix. They are executed on w, the witness of sync, which holds all the
// state a prefix reads.
func Candidates(config *chain.Config, engine rules.Engine, sync *types.Block, w *stateless.Witness, ends []int) ([]common.Hash, error) {
	full, hashes, err := stateless.Siblings(config, engine, sync, w, append([]int{0}, ends...))
	if err != nil {
		return nil, fmt.Errorf("sync block %d: %w", sync.NumberU64(), err)
	}
	// A failed effect is no effect a batch could claim.
	for i, r := range full.Receipts {
		if r.Status != types.ReceiptStatusSuccessful {
			return nil, fmt.Errorf("%w: sync block %d transaction %d", ErrFailedEffect, sync.NumberU64(), i)
		}
	}
	return hashes, nil
}
