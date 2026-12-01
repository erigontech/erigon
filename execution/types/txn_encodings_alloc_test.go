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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/rlp"
)

// storedTxns returns n txns and their stored encodings; txn i carries dataLen(i) bytes of data.
func storedTxns(t *testing.T, n int, dataLen func(i int) int) ([][]byte, []Transaction) {
	t.Helper()
	to := common.HexToAddress("0x0000000000000000000000000000000000000001")
	stored := make([][]byte, n)
	txs := make([]Transaction, n)
	for i := range n {
		txn := &DynamicFeeTransaction{
			CommonTx: CommonTx{Nonce: uint64(i), To: &to, GasLimit: 21000, Data: make([]byte, dataLen(i))},
			ChainID:  u256.Num1,
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		}
		var err error
		stored[i], err = rlp.EncodeToBytes(txn)
		require.NoError(t, err)
		txs[i], err = DecodeTransaction(stored[i])
		require.NoError(t, err)
	}
	return stored, txs
}

func cacheHashes(t *testing.T, e *TxnEncodings, stored [][]byte, txs []Transaction) {
	t.Helper()
	for _, s := range stored {
		require.NoError(t, e.Add(s))
	}
	e.CacheHashes(txs)
}

// A block read with hashes reuses the collection buffers of earlier blocks: what is left per
// block is one slice that holds the cached hashes of all its txns.
func TestTxnEncodingsReuseBuffers(t *testing.T) {
	stored, txs := storedTxns(t, 64, func(i int) int { return 50 + i*10 })
	readBlock := func() {
		e := NewTxnEncodings()
		defer e.Release()
		cacheHashes(t, e, stored, txs)
	}
	readBlock()
	allocs := testing.AllocsPerRun(20, readBlock)
	if !race.Enabled { // the race detector drops sync.Pool puts
		require.LessOrEqual(t, allocs, float64(1), "one hash slice per block")
	}
}

// A released TxnEncodings keeps no reference to an encoding buffer other than its own, even
// after a block of fewer, larger txns moved that buffer to a new array.
func TestTxnEncodingsReleaseDropsEncodings(t *testing.T) {
	e := new(TxnEncodings)
	stored, txs := storedTxns(t, 10, func(int) int { return 100_000 })
	cacheHashes(t, e, stored, txs)
	e.Release()
	stored, txs = storedTxns(t, 2, func(int) int { return 1_000_000 })
	cacheHashes(t, e, stored, txs)
	e.Release()
	for i, m := range e.msgs[:cap(e.msgs)] {
		require.True(t, m == nil, "msgs[%d] kept after Release", i)
	}
}
