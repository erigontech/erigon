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

package execctx

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
)

func TestPickTrieVariant(t *testing.T) {
	v3 := statecfg.ExperimentalCommitmentV3
	t.Cleanup(func() { statecfg.ExperimentalCommitmentV3 = v3 })
	statecfg.ExperimentalCommitmentV3 = false
	require.Equal(t, commitment.VariantParallelHexPatricia, PickTrieVariant())
	statecfg.ExperimentalCommitmentV3 = true
	require.Equal(t, commitment.VariantCommitmentV3, PickTrieVariant())
}

func TestParseTrieVariantKnowsV3(t *testing.T) {
	require.Equal(t, commitment.VariantBinPatriciaTrie, commitment.ParseTrieVariant("bin"))
	require.Equal(t, commitment.VariantCommitmentV3, commitment.ParseTrieVariant("v3"))
	require.Equal(t, commitment.VariantParallelHexPatricia, commitment.ParseTrieVariant("parallel"))
	require.Equal(t, commitment.VariantHexPatriciaTrie, commitment.ParseTrieVariant("hex"))
}
