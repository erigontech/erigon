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

package temporal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

// Substituting staged .kv files swaps the state view and nothing else: the
// block files a read goes through are the live ones either way. A tx that
// pins no block-files view panics on the first block read, which is how the
// staged-batch validators reach a block body.
func TestAnOverriddenStateViewStillPinsTheBlockFiles(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dirs := datadir.New(t.TempDir())

	blockCfg := ethconfig.Defaults.Snapshot
	blockCfg.ChainName = networkname.Test
	blockSnaps := blocksnapshots.NewRoSnapshots(blockCfg, dirs.Snap, log.Root())
	t.Cleanup(blockSnaps.Close)
	require.NoError(t, blockSnaps.OpenFolder())

	stateSnaps := state.NewTest(dirs).MustOpen(ctx)
	t.Cleanup(stateSnaps.Close)

	rawDB := mdbxtest.New(t, dirs.Chaindata, dbcfg.ChainDB)
	db, err := New(rawDB, stateSnaps, blockSnaps)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	require.NoError(t, db.OpenStateSnapshots(ctx))

	plain, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer plain.Rollback()
	require.NotNil(t, plain.(*Tx).BlockFilesRoTx())

	overridden, err := db.BeginTemporalRoWithOverrides(ctx, nil)
	require.NoError(t, err)
	defer overridden.Rollback()
	require.NotNil(t, overridden.(*Tx).BlockFilesRoTx(),
		"an overridden state view must pin the live block files, or every block read through it panics")
}
