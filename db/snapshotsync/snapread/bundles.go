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
		tx, served, err := r.begin(ctx)
		if err != nil {
			yield(Bundle{}, err)
			return
		}
		defer tx.Rollback()
		head := BlockNum(served.Head.Number.Uint64())
		for n := from; n < to; n++ {
			b, err := r.bundle(ctx, tx, n, head)
			if !yield(b, err) || err != nil {
				return
			}
		}
	}
}

// begin opens a read transaction together with the head its files serve.
func (r *Reader) begin(ctx context.Context) (kv.TemporalTx, Served, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	tx, err := r.DB.BeginTemporalRo(ctx)
	return tx, r.served, err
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
	receipts, err := rawdb.ReadReceiptsCacheV2(tx, block, r.txNums)
	if err != nil {
		return Bundle{}, err
	}
	if len(receipts) != len(block.Transactions()) {
		return Bundle{}, fmt.Errorf("receipt cache does not hold all receipts of block %d", n)
	}
	return Bundle{Block: block, Receipts: receipts}, nil
}

type TxNumRange struct{ From, To uint64 }

// TxNums returns the txNums of the blocks [from, to), system transactions included.
func (r *Reader) TxNums(ctx context.Context, from, to BlockNum) (txNums TxNumRange, err error) {
	tx, served, err := r.begin(ctx)
	if err != nil {
		return TxNumRange{}, err
	}
	defer tx.Rollback()
	if head := BlockNum(served.Head.Number.Uint64()); to > head+1 {
		return TxNumRange{}, fmt.Errorf("block %d is past the served head %d", to-1, head)
	}
	if txNums.From, err = r.txNums.Min(ctx, tx, uint64(from)); err != nil {
		return TxNumRange{}, err
	}
	if txNums.To, err = r.txNums.Max(ctx, tx, uint64(to-1)); err != nil {
		return TxNumRange{}, err
	}
	txNums.To++
	return txNums, nil
}
