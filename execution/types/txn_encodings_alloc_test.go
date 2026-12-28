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
	for i, s := range stored {
		require.NoError(t, e.Add(s, txs[i]))
	}
	e.CacheHashes(txs)
}

// requireHashes checks the hashes e computed against the hash of each stored encoding.
func requireHashes(t *testing.T, e *TxnEncodings, stored [][]byte) {
	t.Helper()
	require.Len(t, e.hashes, len(stored))
	for i, s := range stored {
		want, err := TransactionHashFromEncoding(s)
		require.NoError(t, err)
		require.Equal(t, want, common.Hash(e.hashes[i]), "txn %d", i)
	}
}

// forEachTxnHashPath runs f with the batch path, the one SumMany256 runs with a four-lane kernel,
// and with the Sum256 path, whatever kernel this CPU has.
func forEachTxnHashPath(t *testing.T, f func(t *testing.T, batch bool)) {
	for _, batch := range []bool{true, false} {
		t.Run(map[bool]string{true: "batch", false: "sum256"}[batch], func(t *testing.T) { f(t, batch) })
	}
}

// A block read with hashes reuses the collection buffers of earlier blocks: what is left per
// block is one slice that holds the cached hashes of all its txns.
func TestTxnEncodingsReuseBuffers(t *testing.T) {
	forEachTxnHashPath(t, func(t *testing.T, batch bool) {
		stored, txs := storedTxns(t, 64, func(i int) int { return 50 + i*10 })
		readBlock := func() {
			e := newTxnEncodings(len(txs), batch)
			defer e.Release()
			cacheHashes(t, e, stored, txs)
		}
		readBlock()
		allocs := testing.AllocsPerRun(20, readBlock)
		if !race.Enabled { // the race detector drops sync.Pool puts
			require.LessOrEqual(t, allocs, float64(1), "one hash slice per block")
		}
	})
}

// A block larger than the pool cap is hashed in batches: buf stays bounded, so the TxnEncodings
// goes back to the pool and the next block reuses its buffer.
func TestTxnEncodingsLargeBlockBoundedBuffer(t *testing.T) {
	stored, txs := storedTxns(t, 48, func(int) int { return 96 << 10 }) // 4.6 MB, above maxPooledTxnEncodings
	e := newTxnEncodings(len(txs), true)
	cacheHashes(t, e, stored, txs)
	requireHashes(t, e, stored)
	require.LessOrEqual(t, cap(e.buf), 2*(txnEncodingsBatch+len(stored[0])))
	require.True(t, e.reset(), "the buffer is small enough to keep")
}

// A reset TxnEncodings keeps no reference to an encoding buffer other than its own, even after
// a block of fewer, larger txns moved that buffer to a new array. The test never hands e to the
// pool: a second Release of the same e would put it there twice.
func TestTxnEncodingsResetDropsEncodings(t *testing.T) {
	e := newTxnEncodings(10, true)
	stored, txs := storedTxns(t, 10, func(int) int { return 20_000 })
	cacheHashes(t, e, stored, txs)
	require.True(t, e.reset())
	stored, txs = storedTxns(t, 2, func(int) int { return 120_000 }) // 240 KB: buf grows, no batch runs before the end
	e.hashes = make([][32]byte, 0, len(txs))
	cacheHashes(t, e, stored, txs)
	requireHashes(t, e, stored)
	require.True(t, e.reset())
	for i, m := range e.msgs[:cap(e.msgs)] {
		require.True(t, m == nil, "msgs[%d] kept after reset", i)
	}
}

// Two TxnEncodings in use at once are never the same one.
func TestTxnEncodingsPoolHandsOutDistinct(t *testing.T) {
	for range 10 {
		NewTxnEncodings(0).Release()
	}
	a, b := NewTxnEncodings(0), NewTxnEncodings(0)
	defer a.Release()
	defer b.Release()
	require.NotSame(t, a, b)
}
