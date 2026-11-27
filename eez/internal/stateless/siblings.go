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
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

// Siblings verifies block on w and returns, with its result, the hashes of
// its siblings that carry its first n transactions for each n of prefixes:
// block's header over those transactions, their receipts and the state they
// leave. Each prefix executes on w, which holds all the state a prefix
// reads; the prefix of every transaction seals block itself.
func Siblings(config *chain.Config, engine rules.Engine, block *types.Block, w *Witness, prefixes []int) (*Result, []common.Hash, error) {
	full, err := Verify(config, engine, block, w)
	if err != nil {
		return nil, nil, err
	}
	txs := block.Transactions()
	out := make([]common.Hash, 0, len(prefixes))
	for _, n := range prefixes {
		if n < 0 || n > len(txs) {
			return nil, nil, fmt.Errorf("prefix of %d of %d transactions", n, len(txs))
		}
		receipts := full.Receipts[:n]
		h := types.CopyHeader(block.Header())
		h.TxHash = types.DeriveSha(txs[:n])
		h.ReceiptHash = types.DeriveSha(receipts)
		h.Bloom = types.CreateBloom(receipts)
		h.GasUsed = 0
		if n > 0 {
			h.GasUsed = receipts[n-1].CumulativeGasUsed
		}
		res, err := Execute(config, engine, types.NewBlockFromStorage(h.Hash(), h, txs[:n], nil, block.Withdrawals(), nil), w)
		if err != nil {
			return nil, nil, fmt.Errorf("prefix of %d: %w", n, err)
		}
		// A copy: Hash caches, and the root changes after the first.
		sealed := types.CopyHeader(h)
		sealed.Root = res.StateRoot
		out = append(out, sealed.Hash())
	}
	return full, out, nil
}
