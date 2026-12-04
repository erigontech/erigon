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
	"context"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

// Siblings verifies block on w and returns, with its result, the hashes of
// its siblings that carry its first n transactions for each n of prefixes,
// as Seal does.
func Siblings(config *chain.Config, engine rules.Engine, block *types.Block, w *Witness, prefixes []int) (*Result, []common.Hash, error) {
	full, err := Verify(config, engine, block, w)
	if err != nil {
		return nil, nil, err
	}
	hashes, err := Seal(context.Background(), config, engine, block, w, full.Receipts, prefixes)
	if err != nil {
		return nil, nil, err
	}
	return full, hashes, nil
}

// Seal returns the hashes of the siblings of block, verified on w with
// receipts, that carry its first n transactions for each n of prefixes:
// block's header over those transactions, their receipts and the state they
// leave. Each shorter prefix executes on w, which holds all the state a prefix
// reads; the prefix of every transaction is block itself. Seal stops with
// ctx between executions.
func Seal(ctx context.Context, config *chain.Config, engine rules.Engine, block *types.Block, w *Witness, receipts types.Receipts, prefixes []int) ([]common.Hash, error) {
	txs := block.Transactions()
	out := make([]common.Hash, 0, len(prefixes))
	for _, n := range prefixes {
		if n < 0 || n > len(txs) {
			return nil, fmt.Errorf("prefix of %d of %d transactions", n, len(txs))
		}
		if n == len(txs) {
			out = append(out, block.Hash())
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h := types.CopyHeader(block.Header())
		h.TxHash = types.DeriveSha(txs[:n])
		h.ReceiptHash = types.DeriveSha(receipts[:n])
		h.Bloom = types.CreateBloom(receipts[:n])
		h.GasUsed = 0
		if n > 0 {
			h.GasUsed = receipts[n-1].CumulativeGasUsed
		}
		res, err := Execute(config, engine, types.NewBlockFromStorage(h.Hash(), h, txs[:n], nil, block.Withdrawals(), nil), w)
		if err != nil {
			return nil, fmt.Errorf("prefix of %d: %w", n, err)
		}
		// A copy: Hash caches, and the root changes after the first.
		sealed := types.CopyHeader(h)
		sealed.Root = res.StateRoot
		out = append(out, sealed.Hash())
	}
	return out, nil
}
