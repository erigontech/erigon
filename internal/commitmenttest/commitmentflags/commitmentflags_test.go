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

package commitmentflags

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
)

func TestRestore(t *testing.T) {
	previousBin := statecfg.ExperimentalBinCommitment
	previousHexBin := statecfg.ExperimentalHexBinCommitment
	previousV3 := statecfg.ExperimentalCommitmentV3
	previousHash := statecfg.BinCommitmentHash
	previousSchema := statecfg.Schema
	previousSuite := commitment.PBinHashSuiteName()

	t.Run("restores all commitment flags", func(t *testing.T) {
		Restore(t)
		statecfg.ExperimentalBinCommitment = !previousBin
		statecfg.ExperimentalHexBinCommitment = !previousHexBin
		statecfg.ExperimentalCommitmentV3 = !previousV3
		statecfg.BinCommitmentHash = previousHash + "changed"
		statecfg.Schema = statecfg.SchemaGen{}
		suite := "blake3"
		if previousSuite == suite {
			suite = "keccak"
		}
		require.NoError(t, commitment.SetPBinHashSuite(suite))
	})

	require.Equal(t, previousBin, statecfg.ExperimentalBinCommitment)
	require.Equal(t, previousHexBin, statecfg.ExperimentalHexBinCommitment)
	require.Equal(t, previousV3, statecfg.ExperimentalCommitmentV3)
	require.Equal(t, previousHash, statecfg.BinCommitmentHash)
	restoredSchema := statecfg.Schema
	previousSchema.CommitmentDomain.KVWriteVersion = nil
	restoredSchema.CommitmentDomain.KVWriteVersion = nil
	require.Equal(t, previousSchema, restoredSchema)
	require.Equal(t, previousSuite, commitment.PBinHashSuiteName())
}
