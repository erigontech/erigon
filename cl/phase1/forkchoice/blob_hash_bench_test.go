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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

func BenchmarkVerifyKzgCommitmentsAgainstTransactions(b *testing.B) {
	for _, blobCount := range []int{0, 3, 6} {
		b.Run(fmt.Sprintf("blobs=%d", blobCount), func(b *testing.B) {
			cfg, block := benchmarkKzgCommitmentFixture(b, 200, blobCount)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := verifyKzgCommitmentsAgainstTransactions(cfg, block); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func benchmarkKzgCommitmentFixture(tb testing.TB, txCount, blobCount int) (*clparams.BeaconChainConfig, *cltypes.BeaconBlock) {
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
