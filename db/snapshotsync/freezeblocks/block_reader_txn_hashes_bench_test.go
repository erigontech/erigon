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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/types"
)

// benchBlockTxns signs n legacy and dynamic fee txns whose call data sizes cycle from 0 to 1.5 KB.
func benchBlockTxns(b *testing.B, n int) []types.Transaction {
	b.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(b, err)
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	to := common.Address{1}
	dataSizes := []int{0, 68, 132, 200, 356, 516, 1028, 1540}
	txns := make([]types.Transaction, n)
	for i := range txns {
		data := make([]byte, dataSizes[i%len(dataSizes)])
		var txn types.Transaction = types.NewTransaction(uint64(i), to, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), data)
		if i%2 == 1 {
			txn = &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: uint64(i), To: &to, GasLimit: 1_000_000, Data: data},
				ChainID:  *uint256.NewInt(1),
				TipCap:   *uint256.NewInt(1),
				FeeCap:   *uint256.NewInt(2),
			}
		}
		txns[i], err = types.SignTx(txn, *signer, key)
		require.NoError(b, err)
	}
	return txns
}

func BenchmarkBlockTxnHashes(b *testing.B) {
	const blockTxns = 250
	b.Run("files", func(b *testing.B) {
		dirs := datadir.New(b.TempDir())
		db := temporaltest.NewTestDB(b, dirs)
		logger := log.New()
		ver := version.V1_0
		txns := benchBlockTxns(b, blockTxns+2) // the first and last txn ids of a block are its system txns
		createTestHeaderSegment(b, 1, 1000, dirs.Snap, ver, logger)
		createTestBodySegment(b, 1, 1000, dirs.Snap, ver, 0, map[uint64]uint32{5: blockTxns + 2}, logger)
		createTestTxnSegment(b, 1, 1000, dirs.Snap, ver, 0, txns, logger)
		snapshots := db.(HasBlockFiles).DebugBlockFiles()
		require.NoError(b, snapshots.OpenFolder())
		blockReader := NewBlockReader(snapshots)
		tx, err := db.BeginTemporalRo(b.Context())
		require.NoError(b, err)
		defer tx.Rollback()
		require.Len(b, blockReader.view(tx).Segments(snaptype2.Transactions), 1)
		header, err := blockReader.HeaderByNumber(b.Context(), tx, 5)
		require.NoError(b, err)

		b.ReportAllocs()
		for b.Loop() {
			block, txnHashes, _, err := blockReader.BlockTxnHashes(b.Context(), tx, header.Hash(), 5)
			if err != nil || block == nil || len(txnHashes) != blockTxns {
				b.Fatal(err, block == nil, len(txnHashes))
			}
		}
	})
	b.Run("db", func(b *testing.B) {
		db := temporaltest.NewTestDB(b, datadir.New(b.TempDir()))
		blockReader := NewBlockReader(db.(HasBlockFiles).DebugBlockFiles())
		block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), Extra: []byte("bench")}, benchBlockTxns(b, blockTxns), nil, nil, nil, nil)
		rwTx, err := db.BeginRw(b.Context())
		require.NoError(b, err)
		defer rwTx.Rollback()
		require.NoError(b, rawdb.WriteBlock(rwTx, block))
		require.NoError(b, rwTx.Commit())
		tx, err := db.BeginRo(b.Context())
		require.NoError(b, err)
		defer tx.Rollback()

		b.ReportAllocs()
		for b.Loop() {
			read, txnHashes, _, err := blockReader.BlockTxnHashes(b.Context(), tx, block.Hash(), 1)
			if err != nil || read == nil || len(txnHashes) != blockTxns {
				b.Fatal(err, read == nil, len(txnHashes))
			}
		}
	})
}
