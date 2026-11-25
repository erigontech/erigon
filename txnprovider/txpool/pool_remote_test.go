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

package txpool

import (
	"bytes"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func encodeRemoteTxn(t *testing.T, txn *TxnSlot) *TxnSlot {
	t.Helper()
	var encoded bytes.Buffer
	require.NoError(t, txn.Txn.MarshalBinary(&encoded))
	txn.Rlp, txn.Size = encoded.Bytes(), uint32(encoded.Len())
	txn.IDHash = txn.Txn.Hash()
	return txn
}

func remoteSetCodeTxn(t *testing.T, nonce uint64, authorizationCount int) *TxnSlot {
	t.Helper()
	txn := newTestSetCodeTxnSlot(nonce, 0, 1, 2, 100_000)
	txn.Txn.(*types.SetCodeTransaction).Authorizations = make([]types.Authorization, authorizationCount)
	return encodeRemoteTxn(t, txn)
}

func TestRemoteTxnQueueAuthorizationLimit(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	add := func(txns ...*TxnSlot) {
		var slots TxnSlots
		for _, txn := range txns {
			slots.Append(txn, sender[:], false)
		}
		pool.AddRemoteTxns(ctx, slots, nil, nil)
	}
	const half = maxRemoteAuthorizations / 2
	first := remoteSetCodeTxn(t, 0, half)
	second := remoteSetCodeTxn(t, 1, maxRemoteAuthorizations-half)
	extra := remoteSetCodeTxn(t, 2, 1)
	ordinary := encodeRemoteTxn(t, newTestTxnSlot(3, 0, 1, 2, 21_000))

	add(first)
	add(first, second, extra, ordinary)
	require.True(t, slices.Equal(pool.unprocessedRemoteTxns.Txns, []*TxnSlot{first, second, ordinary}), "initial queue")

	pool.removeProcessedRemoteTxns(1)
	add(first, extra)
	require.True(t, slices.Equal(pool.unprocessedRemoteTxns.Txns, []*TxnSlot{second, ordinary, first}), "queue after partial drain")

	pool.removeProcessedRemoteTxns(3)
	add(first, second)
	require.True(t, slices.Equal(pool.unprocessedRemoteTxns.Txns, []*TxnSlot{first, second}), "queue after full drain")
}
