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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/execution/protocol/misc"
)

func TestVerifyKzgCommitmentsAgainstTransactions(t *testing.T) {
	for _, test := range []struct {
		name        string
		blobs       int
		extraCommit bool
		want        error
	}{
		{name: "match", blobs: 3},
		{name: "commitment without blob txn", blobs: 3, extraCommit: true, want: misc.ErrMismatchBlobHashes},
		{name: "above max blobs", blobs: 7, want: misc.ErrMaxBlobGasUsed},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, block := benchmarkKzgCommitmentFixture(t, 200, test.blobs)
			if test.extraCommit {
				block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
			}
			err := verifyKzgCommitmentsAgainstTransactions(cfg, block)
			if test.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.want)
		})
	}
}
