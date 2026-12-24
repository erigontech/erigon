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
	"bytes"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

func TestBodyRlpMatchesBodyEncoding(t *testing.T) {
	txns := MakeBodyRlpTransactions(t)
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
	txns := MakeBodyRlpTransactions(t)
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

func TestBodyRlpServesStoredTxnBytes(t *testing.T) {
	var legacy bytes.Buffer
	require.NoError(t, MakeBodyRlpTransactions(t)[120].MarshalBinary(&legacy))
	fields, _, err := rlp.SplitList(legacy.Bytes())
	require.NoError(t, err)
	_, _, afterNonce, err := rlp.Split(fields)
	require.NoError(t, err)
	fields = append([]byte{0x82, 0x00, 0x05}, afterNonce...) // nonce 5 with a leading zero byte
	nonCanonical := make([]byte, rlp.ListPrefixLen(len(fields)), rlp.ListPrefixLen(len(fields))+len(fields))
	rlp.EncodeListPrefixToBuf(len(fields), nonCanonical)
	nonCanonical = append(nonCanonical, fields...)
	_, err = types.DecodeTransaction(nonCanonical)
	require.Error(t, err)

	t.Run("non-canonical field", func(t *testing.T) {
		want, err := rlp.EncodeToBytes(&types.RawBody{Transactions: [][]byte{nonCanonical}})
		require.NoError(t, err)
		got, err := bodyRlpOfStoredTxns(t, nonCanonical)
		require.NoError(t, err)
		require.Equal(t, want, []byte(got))
	})
	t.Run("malformed framing", func(t *testing.T) {
		got, err := bodyRlpOfStoredTxns(t, legacy.Bytes(), []byte{types.DynamicFeeTxType, 0xc0})
		require.Error(t, err)
		require.Nil(t, got)
	})
}

func bodyRlpOfStoredTxns(t *testing.T, stored ...[]byte) (rlp.RawValue, error) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		_, err := rawdb.WriteRawBody(tx, common.Hash{}, 1, &types.RawBody{Transactions: stored})
		return err
	}))
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	return NewBlockReader(db.(HasBlockFiles).DebugBlockFiles()).BodyRlp(t.Context(), tx, common.Hash{}, 1)
}

func MakeBodyRlpTransactions(t testing.TB) types.Transactions {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	to := common.Address{1}
	data := make([]byte, 128)
	dynamicFee := func(nonce uint64) types.DynamicFeeTransaction {
		return types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: nonce, To: &to, GasLimit: 1_000_000, Data: data},
			ChainID:  *uint256.NewInt(1),
			TipCap:   *uint256.NewInt(1),
			FeeCap:   *uint256.NewInt(2),
		}
	}
	txns := make(types.Transactions, 0, 200)
	nonce := uint64(0)
	add := func(txn types.Transaction) {
		txns = append(txns, types.MustSignNewTx(key, *signer, txn))
		nonce++
	}

	for range 120 {
		txn := dynamicFee(nonce)
		add(&txn)
	}
	for range 40 {
		add(types.NewTransaction(nonce, to, uint256.NewInt(1), 1_000_000, uint256.NewInt(1), data))
	}
	accessList := types.AccessList{
		{Address: common.Address{2}, StorageKeys: []common.Hash{{3}, {4}}},
		{Address: common.Address{5}, StorageKeys: []common.Hash{{6}, {7}}},
	}
	for range 20 {
		txn := &types.AccessListTx{
			LegacyTx: types.LegacyTx{
				CommonTx: types.CommonTx{Nonce: nonce, To: &to, GasLimit: 1_000_000, Data: data},
				GasPrice: *uint256.NewInt(1),
			},
			ChainID:    *uint256.NewInt(1),
			AccessList: accessList,
		}
		add(txn)
	}
	for range 10 {
		txn := &types.BlobTx{
			DynamicFeeTransaction: dynamicFee(nonce),
			MaxFeePerBlobGas:      *uint256.NewInt(3),
			BlobVersionedHashes:   []common.Hash{{1}, {1, 2}},
		}
		add(txn)
	}
	for range 10 {
		txn := &types.SetCodeTransaction{
			DynamicFeeTransaction: dynamicFee(nonce),
			Authorizations: []types.Authorization{
				{ChainID: *uint256.NewInt(1), Address: common.Address{8}, Nonce: nonce},
				{ChainID: *uint256.NewInt(1), Address: common.Address{9}, Nonce: nonce + 1},
			},
		}
		add(txn)
	}
	return txns
}
