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
	"os"
	"path/filepath"
	"testing"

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
		requireBlock(t, openCaplinSnapshots(cfg, dirs, false, logger))
	})

	t.Run("with index and downloader but no preverified.toml", func(t *testing.T) {
		sn := openCaplinSnapshots(cfg, dirs, true, logger)
		t.Cleanup(sn.Close)
		require.Empty(t, sn.Files())
		require.False(t, sn.SegmentsReady())
	})

	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), nil, 0o644))

	t.Run("with index, downloader and preverified.toml", func(t *testing.T) {
		requireBlock(t, openCaplinSnapshots(cfg, dirs, true, logger))
	})

	t.Run("without index, with downloader and preverified.toml", func(t *testing.T) {
		index := snaptype.BeaconBlocks.IdxFileNames(0, snaptype.CaplinMergeLimit)[0]
		require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, index)))
		sn := openCaplinSnapshots(cfg, dirs, true, logger)
		t.Cleanup(sn.Close)
		require.True(t, sn.SegmentsReady())
		require.Empty(t, sn.Files())
	})
}

func TestRunCaplinServiceRefusesPQ(t *testing.T) {
	cfg := clparams.CaplinConfig{
		CustomConfigPath:       "../../../cl/clparams/testdata/pq.yaml",
		CustomGenesisStatePath: filepath.Join(t.TempDir(), "genesis.ssz"),
	}
	dirs := datadir.Open(t.TempDir())
	err := RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	files, err := os.ReadDir(dirs.DataDir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestRunCaplinServiceRejectsUnknownNetwork(t *testing.T) {
	cfg := clparams.CaplinConfig{NetworkId: clparams.CustomNetwork}
	err := RunCaplinService(t.Context(), nil, cfg, datadir.Open(t.TempDir()), nil, nil, nil, nil)
	require.ErrorContains(t, err, "unknown Caplin network")
}
