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

package caplin1

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

func TestOpenCaplinSnapshots(t *testing.T) {
	const step uint64 = 500
	cfg := &clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	logger := log.New()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx := mdbxtest.BeginRw(t, db)
	var parentRoot common.Hash
	for slot := uint64(0); slot < snaptype.CaplinMergeLimit; slot += step {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
		block.Block.Slot = slot
		block.Block.ParentRoot = parentRoot
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		parentRoot = root
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), db, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, log.LvlDebug, logger))

	requireBlock := func(t *testing.T, sn *freezeblocks.CaplinSnapshots) {
		t.Helper()
		t.Cleanup(sn.Close)
		reader := freezeblocks.NewBeaconSnapshotReader(sn, getters.NewExecutionEngineReader(t.Context(), nil), cfg)
		block, err := reader.ReadBlockBySlot(t.Context(), nil, step)
		require.NoError(t, err)
		require.NotNil(t, block)
		require.Equal(t, step, block.Block.Slot)
	}

	t.Run("with index and no downloader", func(t *testing.T) {
		sn := openCaplinSnapshots(cfg, dirs, clparams.CaplinRetention{}, false, logger)
		requireBlock(t, sn)
		sibling := cltypes.NewSignedBeaconBlock(cfg, clparams.Phase0Version)
		sibling.Block.Slot, sibling.Block.ProposerIndex = step, 1
		tx := mdbxtest.BeginRw(t, db)
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, sibling, false))
		root, err := sibling.Block.HashSSZ()
		require.NoError(t, err)
		reader := freezeblocks.NewBeaconSnapshotReader(sn, nil, cfg)
		block, err := reader.ReadBlockByRoot(t.Context(), tx, root)
		require.NoError(t, err)
		require.NotNil(t, block)
		require.Equal(t, sibling.Block.ProposerIndex, block.Block.ProposerIndex)
	})

	t.Run("with index and downloader but no preverified.toml", func(t *testing.T) {
		sn := openCaplinSnapshots(cfg, dirs, clparams.CaplinRetention{}, true, logger)
		t.Cleanup(sn.Close)
		require.Empty(t, sn.Files())
		require.False(t, sn.SegmentsReady())
	})

	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), nil, 0o644))

	t.Run("with index, downloader and preverified.toml", func(t *testing.T) {
		requireBlock(t, openCaplinSnapshots(cfg, dirs, clparams.CaplinRetention{Blocks: true}, true, logger))
	})

	t.Run("without index, with downloader and preverified.toml", func(t *testing.T) {
		index := snaptype.BeaconBlocks.IdxFileNames(0, snaptype.CaplinMergeLimit)[0]
		require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, index)))
		sn := openCaplinSnapshots(cfg, dirs, clparams.CaplinRetention{Blocks: true}, true, logger)
		t.Cleanup(sn.Close)
		require.True(t, sn.SegmentsReady())
		require.Empty(t, sn.Files())
	})
}

func TestOpenCaplinDatabaseClosesDBsOnBeginRwError(t *testing.T) {
	dbPath, blobDir := t.TempDir(), t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	db, blobStorage, closeDBs, err := OpenCaplinDatabase(ctx, dbPath, blobDir, false)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, db)
	require.Nil(t, blobStorage)
	require.Nil(t, closeDBs)

	for _, path := range []string{dbPath, filepath.Join(blobDir, "chaindata")} {
		require.FileExists(t, filepath.Join(path, "mdbx.dat"))
		reopened, err := mdbx.New(dbcfg.CaplinDB, log.New()).Path(path).Open(t.Context())
		if assert.NoError(t, err, path) {
			reopened.Close()
		}
	}
}
