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
	"github.com/erigontech/erigon/common/race"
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
		fixture      func(testing.TB, *types.Body, bool) bodyRlpBenchmarkFixture
		wrapped      bool
		transactions types.Transactions
		withdrawals  []*types.Withdrawal
	}{
		{name: "frozen-binary-nil", fixture: newBodyRlpFrozenFixture, wrapped: false, transactions: identityTxns, withdrawals: nil},
		{name: "frozen-wrapped-empty", fixture: newBodyRlpFrozenFixture, wrapped: true, transactions: identityTxns, withdrawals: []*types.Withdrawal{}},
		{name: "db-wrapped-non-empty", fixture: newBodyRlpDBFixture, wrapped: true, transactions: identityTxns, withdrawals: []*types.Withdrawal{withdrawal}},
		{name: "db-binary-nil", fixture: newBodyRlpDBFixture, wrapped: false, transactions: identityTxns, withdrawals: nil},
		{name: "frozen-zero", fixture: newBodyRlpFrozenFixture, wrapped: false, transactions: types.Transactions{}, withdrawals: []*types.Withdrawal{}},
		{name: "db-zero", fixture: newBodyRlpDBFixture, wrapped: false, transactions: types.Transactions{}, withdrawals: nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := &types.Body{Transactions: tc.transactions, Uncles: uncles, Withdrawals: tc.withdrawals}
			want, err := rlp.EncodeToBytes(body)
			require.NoError(t, err)

			f := tc.fixture(t, body, tc.wrapped)
			got, err := f.blockReader.BodyRlp(t.Context(), f.tx, common.Hash{}, f.height)
			require.NoError(t, err)
			require.Equal(t, want, []byte(got))
		})
	}
}

func TestBodyRlpAllocations(t *testing.T) {
	txns := makeBodyRlpTransactions(t)
	for _, tc := range bodyRlpBenchmarkCases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc.fixture(t, &types.Body{Transactions: txns}, tc.wrapped)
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
