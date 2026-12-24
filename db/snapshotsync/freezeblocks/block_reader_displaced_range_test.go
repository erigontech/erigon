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
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

// Writes two blocks of one transaction each and removes the first block's rows,
// so a read of it is positioned by a seek onto the second block's transaction.
func newDisplacedRangeReader(t *testing.T) (*BlockReader, kv.TemporalTx, map[uint64]common.Hash) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	hashes := map[uint64]common.Hash{}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for n := uint64(1); n <= 2; n++ {
			header := &types.Header{Number: *uint256.NewInt(n), Extra: []byte{byte(n)}}
			hash := header.Hash()
			hashes[n] = hash
			if err := rawdb.WriteHeader(tx, header); err != nil {
				return err
			}
			body := &types.Body{Transactions: types.Transactions{
				types.NewTransaction(n, common.Address{0xd2}, uint256.NewInt(1), 21_000, uint256.NewInt(1_000_000_000), nil),
			}}
			if err := rawdb.WriteBody(tx, hash, n, body); err != nil {
				return err
			}
			if err := rawdb.WriteCanonicalHash(tx, hash, n); err != nil {
				return err
			}
		}
		h := hashes[1]
		stored, err := rawdb.ReadBodyForStorageByKey(tx, append(binary.BigEndian.AppendUint64(nil, 1), h[:]...))
		if err != nil {
			return err
		}
		return tx.Delete(kv.EthTx, binary.BigEndian.AppendUint64(nil, stored.BaseUnsafeTxNum.First().U64()))
	}))

	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	return NewBlockReader(db.(HasBlockFiles).DebugBlockFiles()), tx, hashes
}

// The block reader's db path takes a count of rows from kv.EthTx the same way
// rawdb does, so it must refuse a displaced range rather than serve another
// block's transactions under this block's hash.
func TestBlockReaderRefusesADisplacedRange(t *testing.T) {
	t.Parallel()
	r, tx, hashes := newDisplacedRangeReader(t)

	t.Run("BodyWithRawTransactions", func(t *testing.T) {
		_, err := r.BodyWithRawTransactions(t.Context(), tx, hashes[1], 1)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("BodyRlp", func(t *testing.T) {
		_, err := r.BodyRlp(t.Context(), tx, hashes[1], 1)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("BlockTxnHashes", func(t *testing.T) {
		_, _, _, err := r.BlockTxnHashes(t.Context(), tx, hashes[1], 1)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})
	t.Run("BlockWithSenders", func(t *testing.T) {
		_, _, err := r.BlockWithSenders(t.Context(), tx, hashes[1], 1)
		require.ErrorIs(t, err, rawdb.ErrTxnRangeDisplaced)
	})

	t.Run("the intact block above is served", func(t *testing.T) {
		body, err := r.BodyWithRawTransactions(t.Context(), tx, hashes[2], 2)
		require.NoError(t, err)
		require.Len(t, body.Transactions, 1)
	})
}
