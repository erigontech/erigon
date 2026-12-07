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
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

func TestBodyRlpMatchesBodyEncoding(t *testing.T) {
	txns := makeBodyRlpTransactions(t)
	identityTxns := types.Transactions{txns[0], txns[120], txns[160], txns[180], txns[190], signTxns(t, 1)[0]}
	uncles := []*types.Header{{Number: *uint256.NewInt(1), GasLimit: 1, Extra: []byte{1}}}
	withdrawal := &types.Withdrawal{Index: 1, Validator: 2, Address: common.Address{3}, Amount: 4}

	cases := []struct {
		name         string
		read         func(*testing.T, *types.Body, bool) (rlp.RawValue, error)
		wrapped      bool
		transactions types.Transactions
		withdrawals  []*types.Withdrawal
	}{
		{name: "frozen-binary-nil", read: bodyRlpFromFrozen, wrapped: false, transactions: identityTxns, withdrawals: nil},
		{name: "frozen-wrapped-empty", read: bodyRlpFromFrozen, wrapped: true, transactions: identityTxns, withdrawals: []*types.Withdrawal{}},
		{name: "db-wrapped-non-empty", read: bodyRlpFromDB, wrapped: true, transactions: identityTxns, withdrawals: []*types.Withdrawal{withdrawal}},
		{name: "db-binary-nil", read: bodyRlpFromDB, wrapped: false, transactions: identityTxns, withdrawals: nil},
		{name: "frozen-zero", read: bodyRlpFromFrozen, wrapped: false, transactions: types.Transactions{}, withdrawals: []*types.Withdrawal{}},
		{name: "db-zero", read: bodyRlpFromDB, wrapped: false, transactions: types.Transactions{}, withdrawals: nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := &types.Body{Transactions: tc.transactions, Uncles: uncles, Withdrawals: tc.withdrawals}
			want, err := rlp.EncodeToBytes(body)
			require.NoError(t, err)

			got, err := tc.read(t, body, tc.wrapped)
			require.NoError(t, err)
			require.Equal(t, want, []byte(got))
		})
	}
}

func TestBodyRlpAllocations(t *testing.T) {
	txns := makeBodyRlpTransactions(t)
	for _, tc := range bodyRlpBenchmarkCases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc.fixture(t, txns)
			allocs := testing.AllocsPerRun(100, func() {
				body, err := fixture.blockReader.BodyRlp(t.Context(), fixture.tx, common.Hash{}, fixture.height)
				if err != nil {
					t.Fatal(err)
				}
				if len(body) == 0 {
					t.Fatal("empty body")
				}
			})
			if !race.Enabled {
				require.Less(t, allocs, float64(len(txns)))
			}
		})
	}
}

func bodyRlpFromFrozen(t *testing.T, body *types.Body, wrapped bool) (rlp.RawValue, error) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	logger := log.New()
	ver := version.V1_0

	createTestSegmentFile(t, 1, 2, snaptype2.Enums.Headers, dirs.Snap, ver, logger)
	createTestBodySegmentWithBody(t, 1, 2, dirs.Snap, ver, func(uint64) *types.BodyForStorage {
		return &types.BodyForStorage{
			BaseTxnID:   0,
			TxCount:     types.TxCountToTxAmount(len(body.Transactions)),
			Uncles:      body.Uncles,
			Withdrawals: body.Withdrawals,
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
	blockReader := NewBlockReader(snapshots)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	return blockReader.BodyRlp(t.Context(), tx, common.Hash{}, 1)
}

func bodyRlpFromDB(t *testing.T, body *types.Body, binaryStored bool) (rlp.RawValue, error) {
	t.Helper()
	db, tx := temporaltest.NewTestTx(t)
	blockHeight := uint64(1)
	if binaryStored {
		rawBody, bodyErr := body.BinaryRawBody()
		require.NoError(t, bodyErr)
		_, err := rawdb.WriteRawBody(tx, common.Hash{}, blockHeight, rawBody)
		require.NoError(t, err)
	} else {
		require.NoError(t, rawdb.WriteBody(tx, common.Hash{}, blockHeight, body))
	}
	return NewBlockReader(db.(HasBlockFiles).DebugBlockFiles()).BodyRlp(t.Context(), tx, common.Hash{}, blockHeight)
}
