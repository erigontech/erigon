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

package snapshot

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

// TestSubdirForName_EveryConsensusStateTypeIsPlaced: .seg and .idx occur in
// both the top-level tree and caplin/, so the extension cannot say which.
// The role token can, and the registry enumerates it.
func TestSubdirForName_EveryConsensusStateTypeIsPlaced(t *testing.T) {
	t.Parallel()
	for _, typ := range snaptype.CaplinStateSnapshotTypes {
		for _, ext := range []string{"seg", "idx"} {
			name := fmt.Sprintf("v1.1-000000-000010-%s.%s", typ.Name(), ext)
			require.Equal(t, "caplin", SubdirForName(name), "name=%q", name)
		}
	}
}

// TestSubdirForName_ExecutionTypesStayAtTheTopLevel pins the measured layout:
// the execution roles and the consensus *block* roles share the top level,
// and only the consensus state tree is split off.
func TestSubdirForName_ExecutionTypesStayAtTheTopLevel(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"v1.1-000000-000100-headers.seg",
		"v1.1-000000-000100-bodies.seg",
		"v1.1-000000-000100-transactions.seg",
		"v1.1-000000-000100-transactions-to-block.idx",
		"v1.1-000000-000100-headers.idx",
		"v1.1-000000-000010-beaconblocks.seg",
		"v1.1-000000-000010-blobsidecars.seg",
	} {
		require.Empty(t, SubdirForName(name), "name=%q", name)
	}
}

// TestRelPathForName_PlacesAConsensusStateFileOnce: the inventory mixes bare
// and already-relative spellings, so placing must converge both.
func TestRelPathForName_PlacesAConsensusStateFileOnce(t *testing.T) {
	t.Parallel()
	const want = "caplin/v1.1-000000-000010-BlockRoot.seg"
	for _, in := range []string{
		"v1.1-000000-000010-BlockRoot.seg",
		"caplin/v1.1-000000-000010-BlockRoot.seg",
	} {
		require.Equal(t, want, RelPathForName(in), "input=%q", in)
		require.Equal(t, want, RelPathForName(RelPathForName(in)), "double-call input=%q", in)
	}
	require.Equal(t, "/snap/"+want, PathForName("/snap", "v1.1-000000-000010-BlockRoot.seg"))
}
