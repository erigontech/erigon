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

package freezeblocks

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
)

var ErrCountsDisagreeWithName = errors.New("snapshot entry counts disagree with the range its name spells")

// systemTxnsPerBlock is how many of a block's transaction-file entries are
// system txns, which are stored as empty words. BaseTxnID is the first and
// LastSystemTx the last, so a clean range holds this many per block whatever
// its real transactions are.
const systemTxnsPerBlock = 2

// VerifyCountsAgainstName checks a block snapshot's header counts against the
// range its filename promises. It reads only the header, so it is affordable
// on every file.
func VerifyCountsAgainstName(f snaptype.FileInfo) error {
	if f.Type == nil {
		return nil
	}
	blocks := f.To - f.From
	if blocks == 0 {
		return nil
	}

	d, err := seg.NewDecompressor(f.Path)
	if err != nil {
		return err
	}
	defer d.Close()

	switch {
	case oneEntryPerBlock(f.Type):
		if got := uint64(d.Count()); got != blocks {
			return fmt.Errorf("%w: %s holds %d entries for %d blocks",
				ErrCountsDisagreeWithName, f.Name(), got, blocks)
		}
	case f.Type.Enum() == snaptype2.Enums.Transactions:
		want := systemTxnsPerBlock * blocks
		if got := uint64(d.EmptyWordsCount()); got != want {
			return fmt.Errorf("%w: %s holds %d system txns for %d blocks, expected %d",
				ErrCountsDisagreeWithName, f.Name(), got, blocks, want)
		}
	}
	return nil
}
