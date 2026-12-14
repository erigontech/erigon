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
	"fmt"
	"testing"

	"github.com/erigontech/erigon/cl/cltypes"
)

func BenchmarkVerifyKzgCommitmentsAgainstTransactions(b *testing.B) {
	for _, blobCount := range []int{0, 3, 6} {
		b.Run(fmt.Sprintf("blobs=%d", blobCount), func(b *testing.B) {
			cfg, block := kzgCommitmentFixture(b, 200, blobCount)
			expectedBlobHashes := cltypes.VersionedHashesFromCommitments(block.Body.BlobKzgCommitments)
			b.ReportAllocs()
			for b.Loop() {
				if err := verifyKzgCommitmentsAgainstTransactions(cfg, block, expectedBlobHashes); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
