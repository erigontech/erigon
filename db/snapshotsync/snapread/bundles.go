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

package snapread

import (
	"context"
	"fmt"
	"iter"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

type BlockNum uint64

// Bundle is a block with the receipts of its transactions, in order.
type Bundle struct {
	Block    *types.Block
	Receipts types.Receipts
}

// Bundles yields the blocks [from, to) with their receipts. It ends after the first error.
func (r *Reader) Bundles(ctx context.Context, from, to BlockNum) iter.Seq2[Bundle, error] {
	return func(yield func(Bundle, error) bool) {
		tx, err := r.DB.BeginTemporalRo(ctx)
		if err != nil {
			yield(Bundle{}, err)
			return
		}
		defer tx.Rollback()
		head := BlockNum(r.Served.Head.Number.Uint64())
		for n := from; n < to; n++ {
			b, err := r.bundle(ctx, tx, n, head)
			if !yield(b, err) || err != nil {
				return
			}
		}
	}
}

func (r *Reader) bundle(ctx context.Context, tx kv.TemporalTx, n, head BlockNum) (Bundle, error) {
	if n > head {
		return Bundle{}, fmt.Errorf("block %d is past the served head %d", n, head)
	}
	block, err := r.Blocks.BlockByNumber(ctx, tx, uint64(n))
	if err != nil {
		return Bundle{}, err
	}
	if block == nil {
		return Bundle{}, fmt.Errorf("block %d not found in block segments", n)
	}
	receipts, err := rawdb.ReadReceiptsCacheV2(tx, block, r.Blocks.TxnumReader())
	if err != nil {
		return Bundle{}, err
	}
	if len(receipts) != len(block.Transactions()) {
		return Bundle{}, fmt.Errorf("receipt cache does not hold all receipts of block %d", n)
	}
	return Bundle{Block: block, Receipts: receipts}, nil
}
