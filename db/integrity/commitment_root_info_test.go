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

package integrity

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Every caller reads PartialBlock as "this root cannot be checked against a
// header". Phase A never reads the block's txnum range, so an info without one
// has not established alignment and must not answer as though it had.
func TestCommitmentRootInfo_PartialBlock(t *testing.T) {
	t.Parallel()

	require.True(t, CommitmentRootInfo{TxNum: 160546874}.PartialBlock(),
		"Phase A alone cannot place a root at a block's end")
	require.True(t, CommitmentRootInfo{TxNum: 160546874, BlockMaxTxNum: 160546900}.PartialBlock(),
		"a record before the block's last txnum is mid-block")
	require.False(t, CommitmentRootInfo{TxNum: 160546874, BlockMaxTxNum: 160546874}.PartialBlock(),
		"a record at the block's last txnum is what a header records")
}
