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

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
)

// heldTxNums answers the last txNum of a block that is not held from the body of the next one.
// rawdbv3 takes a block's first txNum as the last of the block before it, which segments of a
// block range do not hold for their first block.
type heldTxNums struct {
	rawdbv3.TxBlockIndex
	blocks *freezeblocks.BlockReader
}

func newHeldTxNums(blocks *freezeblocks.BlockReader) rawdbv3.TxNumsReader {
	return rawdbv3.TxNums.WithCustomReadTxNumFunc(heldTxNums{freezeblocks.TxBlockIndexFromBlockReader(blocks), blocks})
}

func (h heldTxNums) MaxTxNum(ctx context.Context, tx kv.Tx, c kv.Cursor, blockNum uint64) (uint64, bool, error) {
	maxTxNum, ok, err := h.TxBlockIndex.MaxTxNum(ctx, tx, c, blockNum)
	if ok || err != nil {
		return maxTxNum, ok, err
	}
	next, err := h.blocks.CanonicalBodyForStorage(ctx, tx, blockNum+1)
	if err != nil || next == nil {
		return 0, false, err
	}
	return next.BaseTxnID.U64() - 1, true, nil
}
