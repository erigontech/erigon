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

package snapshotsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv/prune"
)

// A bounded node pays disk and bandwidth for every file it fetches, and can
// never answer a read from one below its frontier. The policy that decides what
// it keeps has to answer per file, so every path that fetches can ask it.
func TestPruneKeeperRefusesWhatTheNodeWillNeverRead(t *testing.T) {
	t.Parallel()

	const offeredTip = 4_000_000
	minimal := NewPruneKeeper(prune.MinimalMode, nil, offeredTip)

	require.True(t, minimal.Keeps("domain/v1.0-accounts.0-1024.kv"),
		"state itself is what a minimal node runs on")
	require.True(t, minimal.Keeps("salt-state.txt"))
	require.True(t, minimal.Keeps("v1.0-000000-000500-headers.seg"),
		"headers are tiny and every ancestor lookup needs them")

	require.False(t, minimal.Keeps("history/v1.0-accountsHistory.0-1024.v"),
		"history is the archive's, and a minimal node rebuilds its own window by executing")
	require.False(t, minimal.Keeps("idx/v1.0-accountsIdx.0-1024.ef"))
	require.False(t, minimal.Keeps("accessor/v1.0-accountsHistory.0-1024.vi"))

	require.False(t, minimal.Keeps("v1.0-000000-000500-bodies.seg"),
		"bodies below the block window would be pruned straight after landing")
	require.False(t, minimal.Keeps("v1.0-000000-000500-transactions.seg"))
	require.True(t, minimal.Keeps("v1.0-003990-004000-bodies.seg"),
		"bodies inside the window are the ones the node executes")
}

// An archive keeps everything, and an uninitialised mode must not be read as
// one that prunes: refusing a file a node needs is worse than fetching one it
// does not.
func TestPruneKeeperKeepsEverythingWithoutABoundedPolicy(t *testing.T) {
	t.Parallel()

	names := []string{
		"domain/v1.0-accounts.0-1024.kv",
		"history/v1.0-accountsHistory.0-1024.v",
		"idx/v1.0-accountsIdx.0-1024.ef",
		"v1.0-000000-000500-bodies.seg",
		"v1.0-000000-000500-transactions.seg",
	}
	for _, k := range []PruneKeeper{
		NewPruneKeeper(prune.ArchiveMode, nil, 4_000_000),
		NewPruneKeeper(prune.Mode{}, nil, 4_000_000),
	} {
		for _, name := range names {
			require.True(t, k.Keeps(name), "%s under %s", name, k.mode.String())
		}
	}
}

// A policy with no tip to measure against cannot place the block window, and
// must not guess: an unplaced window keeps the blocks rather than refusing
// them. History needs no tip — it is all or nothing.
func TestPruneKeeperWithoutATipKeepsBlocksAndStillRefusesHistory(t *testing.T) {
	t.Parallel()

	k := NewPruneKeeper(prune.MinimalMode, nil, 0)
	require.True(t, k.Keeps("v1.0-000000-000500-bodies.seg"))
	require.False(t, k.Keeps("history/v1.0-accountsHistory.0-1024.v"))
}
