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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

func BenchmarkBodyRlp(b *testing.B) {
	txns := MakeBodyRlpTransactions(b)
	for _, tc := range bodyRlpBenchmarkCases {
		b.Run(tc.name, func(b *testing.B) {
			fixture := tc.fixture(b, &types.Body{Transactions: txns}, tc.wrapped)

			bodyRlp, err := fixture.blockReader.BodyRlp(b.Context(), fixture.tx, common.Hash{}, fixture.height)
			require.NoError(b, err)
			require.NotEmpty(b, bodyRlp)
			var body types.Body
			require.NoError(b, rlp.DecodeBytes(bodyRlp, &body))
			require.Len(b, body.Transactions, len(txns))

			b.ReportAllocs()
			for b.Loop() {
				if _, err := fixture.blockReader.BodyRlp(b.Context(), fixture.tx, common.Hash{}, fixture.height); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

var bodyRlpBenchmarkCases = []struct {
	name    string
	fixture func(testing.TB, *types.Body, bool) bodyRlpBenchmarkFixture
	wrapped bool
}{
	{name: "frozen", fixture: newBodyRlpFrozenFixture, wrapped: false},
	{name: "db", fixture: newBodyRlpDBFixture, wrapped: true},
}

type bodyRlpBenchmarkFixture struct {
	blockReader *BlockReader
	tx          kv.TemporalTx
	height      uint64
}

func newBodyRlpFrozenFixture(t testing.TB, body *types.Body, wrapped bool) bodyRlpBenchmarkFixture {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	createTestSegmentFile(t, 1, 2, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestBodySegmentWithBody(t, 1, 2, dirs.Snap, ver, func(uint64) *types.BodyForStorage {
		return &types.BodyForStorage{
			BaseUnsafeTxNum: 0,
			TxCount:         types.TxCountToTxAmount(len(body.Transactions)),
			Uncles:          body.Uncles,
			Withdrawals:     body.Withdrawals,
		}
	}, logger)
	switch {
	case len(body.Transactions) == 0:
		createTestSegmentFile(t, 1, 2, snaptype2.Enums.Transactions, dirs.Snap, ver, logger)
	case wrapped:
		createTestStoredTxnSegment(t, 1, 2, dirs.Snap, ver, 1, body.Transactions, body.RawBody().Transactions, logger)
	default:
		createTestTxnSegment(t, 1, 2, dirs.Snap, ver, 1, body.Transactions, logger)
	}

	snapshots := db.(HasBlockFiles).DebugBlockFiles()
	require.NoError(t, snapshots.OpenFolder())
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	return bodyRlpBenchmarkFixture{blockReader: NewBlockReader(snapshots), tx: tx, height: 1}
}

func newBodyRlpDBFixture(t testing.TB, body *types.Body, wrapped bool) bodyRlpBenchmarkFixture {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	blockHeight := uint64(1)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if wrapped {
			return rawdb.WriteBody(tx, common.Hash{}, blockHeight, body)
		}
		rawBody, err := body.BinaryRawBody()
		if err != nil {
			return err
		}
		_, err = rawdb.WriteRawBody(tx, common.Hash{}, blockHeight, rawBody)
		return err
	}))

	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	return bodyRlpBenchmarkFixture{blockReader: NewBlockReader(db.(HasBlockFiles).DebugBlockFiles()), tx: tx, height: blockHeight}
}
