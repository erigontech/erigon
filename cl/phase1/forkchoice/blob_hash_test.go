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

package forkchoice

import (
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

func TestVerifyKzgCommitmentsAgainstTransactions(t *testing.T) {
	for _, test := range []struct {
		name        string
		blobs       int
		extraCommit bool
		want        error
	}{
		{name: "no blobs", blobs: 0},
		{name: "match", blobs: 3},
		{name: "commitment without blob txn", blobs: 3, extraCommit: true, want: misc.ErrMismatchBlobHashes},
		{name: "above max blobs", blobs: 7, want: misc.ErrMaxBlobGasUsed},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, block := kzgCommitmentFixture(t, 200, test.blobs)
			if test.extraCommit {
				block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
			}
			expectedBlobHashes := cltypes.VersionedHashesFromCommitments(block.Body.BlobKzgCommitments)
			err := verifyKzgCommitmentsAgainstTransactions(cfg, block, expectedBlobHashes)
			if test.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.want)
		})
	}
}

func kzgCommitmentFixture(tb testing.TB, txCount, blobCount int) (*clparams.BeaconChainConfig, *cltypes.BeaconBlock) {
	tb.Helper()
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewBeaconBlock(cfg, clparams.DenebVersion)

	blobHashes := make([]common.Hash, blobCount)
	for i := range blobCount {
		var commitment cltypes.KZGCommitment
		_, _ = rand.Read(commitment[:])
		vh, err := utils.KzgCommitmentToVersionedHash(common.Bytes48(commitment))
		require.NoError(tb, err)
		blobHashes[i] = vh
		block.Body.BlobKzgCommitments.Append(&commitment)
	}

	to := common.Address{0x01}
	transactions := make(types.Transactions, txCount)
	for i := range txCount {
		if i < blobCount {
			transactions[i] = &types.BlobTx{
				DynamicFeeTransaction: types.DynamicFeeTransaction{
					CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 100_000, To: &to},
				},
				BlobVersionedHashes: []common.Hash{blobHashes[i]},
			}
		} else {
			transactions[i] = &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 100_000, To: &to},
			}
		}
	}
	raw, err := types.MarshalTransactionsBinary(transactions)
	require.NoError(tb, err)
	block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(raw)
	block.Body.ExecutionPayload.BlobGasUsed = uint64(blobCount) * params.GasPerBlob

	return cfg, block
}
