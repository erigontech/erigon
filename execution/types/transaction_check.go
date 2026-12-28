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

package types

import (
	"github.com/erigontech/erigon/common"
)

// CheckTransactionBinary returns an error if UnmarshalTransactionFromBinary(data, false) fails, or if data is a frame
// transaction whose GasLimits fail. It passes each blob versioned hash to blobHash in order. The decoded transaction
// is not kept, so a caller that checks transactions one at a time holds at most one of them in memory.
func CheckTransactionBinary(data []byte, blobHash func(common.Hash)) error {
	txn, err := UnmarshalTransactionFromBinary(data, false /* blobTxnsAreWrappedWithBlobs */)
	if err != nil {
		return err
	}
	if frame, ok := txn.Unwrap().(*FrameTransaction); ok {
		if _, _, _, err := frame.GasLimits(); err != nil {
			return err
		}
	}
	for _, h := range txn.GetBlobHashes() {
		blobHash(h)
	}
	return nil
}
