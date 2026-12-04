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

package stateless

import (
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

// errFinalization reports a block whose finalization changes the state: the
// roots of its prefixes before finalization are not those of the prefixes
// executed as blocks.
var errFinalization = errors.New("finalization changes the state")

// Siblings verifies block on w and returns, with its result, the hashes of
// its siblings that carry its first n transactions for each n of prefixes:
// block's header over those transactions, their receipts and the state they
// leave. Their roots come from block's one execution, as executing each
// prefix would leave them where finalization changes no state; a block whose
// finalization does is refused.
func Siblings(config *chain.Config, engine rules.Engine, block *types.Block, w *Witness, prefixes []int) (*Result, []common.Hash, error) {
	res, err := Verify(config, engine, block, w, WithPrefixRoots(append(slices.Clone(prefixes), len(block.Transactions()))))
	if err != nil {
		return nil, nil, err
	}
	hashes, err := siblingHashes(block, res, prefixes)
	if err != nil {
		return nil, nil, err
	}
	return res, hashes, nil
}

// siblingHashes returns the hashes of block's siblings for prefixes from res,
// its execution recording the roots of prefixes and then of every
// transaction.
func siblingHashes(block *types.Block, res *Result, prefixes []int) ([]common.Hash, error) {
	if unfinalized := res.PrefixRoots[len(prefixes)]; unfinalized != res.StateRoot {
		return nil, fmt.Errorf("%w: block %d: root %x before it, %x after", errFinalization, block.NumberU64(), unfinalized, res.StateRoot)
	}
	txs := block.Transactions()
	out := make([]common.Hash, len(prefixes))
	for i, n := range prefixes {
		h := types.CopyHeader(block.Header())
		h.TxHash = types.DeriveSha(txs[:n])
		h.ReceiptHash = types.DeriveSha(res.Receipts[:n])
		h.Bloom = types.CreateBloom(res.Receipts[:n])
		h.GasUsed = 0
		if n > 0 {
			h.GasUsed = res.Receipts[n-1].CumulativeGasUsed
		}
		h.Root = res.PrefixRoots[i]
		out[i] = h.Hash()
	}
	return out, nil
}
