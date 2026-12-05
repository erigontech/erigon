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
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// errFinalization reports a block whose finalization changes the state: the
// roots of its prefixes before finalization are not those of the prefixes
// executed as blocks.
var errFinalization = errors.New("finalization changes the state")

// Siblings verifies block on w and returns, with its result, the hashes of
// its siblings that carry its first n transactions for each n of prefixes,
// in ascending order:
// block's header over those transactions, their receipts and the state they
// leave. Their roots come from block's one execution, as executing each
// prefix would leave them where finalization changes no state; a block whose
// finalization does is refused.
func Siblings(config *chain.Config, engine rules.Engine, block *types.Block, w *Witness, prefixes []int, opts ...Option) (*Result, []common.Hash, error) {
	opts = append(slices.Clip(opts), WithPrefixRoots(append(slices.Clone(prefixes), len(block.Transactions()))))
	res, err := Verify(config, engine, block, w, opts...)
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
	// The tries and the bloom take each transaction and its receipt once, in
	// order: each root rehashes only the paths the prefix adds.
	txs := block.Transactions()
	txTrie, receiptTrie := trie.NewTestRLPTrie(common.Hash{}), trie.NewTestRLPTrie(common.Hash{})
	var bloom types.Bloom
	var buf bytes.Buffer
	added := 0
	out := make([]common.Hash, len(prefixes))
	for i, n := range prefixes {
		if n < added {
			return nil, fmt.Errorf("block %d: prefix of %d after one of %d", block.NumberU64(), n, added)
		}
		for ; added < n; added++ {
			key, err := rlp.EncodeToBytes(uint64(added))
			if err != nil {
				return nil, err
			}
			buf.Reset()
			txs.EncodeIndex(added, &buf)
			txTrie.Update(key, bytes.Clone(buf.Bytes()))
			buf.Reset()
			res.Receipts.EncodeIndex(added, &buf)
			receiptTrie.Update(key, bytes.Clone(buf.Bytes()))
			b := types.CreateBloom(res.Receipts[added : added+1])
			bloom.Or(&b)
		}
		h := types.CopyHeader(block.Header())
		h.TxHash, h.ReceiptHash, h.Bloom = txTrie.Hash(), receiptTrie.Hash(), bloom
		h.GasUsed = 0
		if n > 0 {
			h.GasUsed = res.Receipts[n-1].CumulativeGasUsed
		}
		h.Root = res.PrefixRoots[i]
		out[i] = h.Hash()
	}
	return out, nil
}
