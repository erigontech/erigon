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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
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
		requireBlock(t, openCaplinSnapshots(cfg, chainspec.MainnetChainID, dirs, false, logger))
	})

	t.Run("with index and downloader but no preverified.toml", func(t *testing.T) {
		sn := openCaplinSnapshots(cfg, chainspec.MainnetChainID, dirs, true, logger)
		t.Cleanup(sn.Close)
		require.Empty(t, sn.Files())
		require.False(t, sn.SegmentsReady())
	})

	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), nil, 0o644))

	t.Run("with index, downloader and preverified.toml", func(t *testing.T) {
		requireBlock(t, openCaplinSnapshots(cfg, chainspec.MainnetChainID, dirs, true, logger))
	})

	t.Run("without index, with downloader and preverified.toml", func(t *testing.T) {
		index := snaptype.BeaconBlocks.IdxFileNames(0, snaptype.CaplinMergeLimit)[0]
		require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, index)))
		sn := openCaplinSnapshots(cfg, chainspec.MainnetChainID, dirs, true, logger)
		t.Cleanup(sn.Close)
		require.True(t, sn.SegmentsReady())
		require.Empty(t, sn.Files())
	})
}

func TestRetireBlobSnapshotsAfterStartup(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const floor, end = 2 * limit, 4 * limit
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	files := func(from uint64) []string {
		f := snaptype.BlobSidecars.FileInfo("", from, from+limit)
		return []string{f.Name(), snaptype.BlobSidecars.IdxFileName(f.Version, f.From, f.To)}
	}
	retired := append(files(0), files(limit)...)
	kept := append(files(floor), files(floor+limit)...)
	var published string
	for _, name := range append(retired, kept...) {
		published += fmt.Sprintf("%q = \"aa\"\n", name)
	}
	previous := append([]byte{}, snapcfg.GetToml(cfg.ConfigName)...)
	original, _ := snapcfg.KnownCfg(cfg.ConfigName)
	t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(cfg.ConfigName, previous, original.Local)) })
	require.NoError(t, snapcfg.SetToml(cfg.ConfigName, []byte(published), false))

	for _, tc := range []struct {
		name      string
		statError bool
	}{
		{name: "missing preverified.toml after reset"},
		{name: "preverified.toml stat error", statError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			logger := log.New()
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
			noBlobs := func(kv.Tx, uint64) (uint64, bool, error) { return 0, false, nil }
			require.NoError(t, freezeblocks.DumpBlobsSidecar(t.Context(), store, db, 0, end, 0, dirs, 1, noBlobs, log.LvlDebug, logger))
			for _, name := range retired {
				require.FileExists(t, filepath.Join(dirs.Snap, name))
			}

			marker := dirs.PreverifiedPath()
			if tc.statError {
				require.NoError(t, os.Symlink(marker, marker))
				_, err := dir.FileExist(marker)
				require.Error(t, err)
			} else {
				require.NoFileExists(t, marker)
			}
			client := downloaderproto.NewMockDownloaderClient(gomock.NewController(t))
			client.EXPECT().Delete(gomock.Any(), gomock.Any())
			snDownloader := downloader.NewRpcClient(client, dirs.Snap)
			sn := openCaplinSnapshots(&cfg, chainspec.MainnetChainID, dirs, true, logger)
			t.Cleanup(sn.Close)
			require.False(t, sn.SegmentsReady())
			if tc.statError {
				require.NoError(t, dir.RemoveFile(marker))
			}
			require.NoError(t, os.WriteFile(marker, []byte(published), 0o644))

			a := antiquary.NewAntiquary(t.Context(), store, nil, nil, &cfg, dirs, snDownloader, db, nil, sn, nil, nil, logger, false, false, false, false, 0, nil, nil)
			require.NoError(t, a.RetireBlobSnapshotsBelow(floor, true))
			for _, name := range retired {
				require.NoFileExists(t, filepath.Join(dirs.Snap, name))
			}
			for _, name := range kept {
				require.FileExists(t, filepath.Join(dirs.Snap, name))
			}
			require.Equal(t, end, sn.FrozenBlobs())
		})
	}
}

func TestRetireBlobSnapshotsUsesNetworkList(t *testing.T) {
	for _, tc := range []struct {
		network    string
		customName string
	}{
		{network: "mainnet"},
		{network: "sepolia"},
		{network: "hoodi"},
		{network: "gnosis"},
		{network: "chiado"},
		{network: "bloatnet"},
		{network: "mainnet", customName: "mainnet"},
		{network: "mainnet", customName: "unknown-custom"},
	} {
		name := tc.network
		if tc.customName != "" {
			name += " custom " + tc.customName
		}
		t.Run(name, func(t *testing.T) {
			_, beaconCfg, networkID, err := clparams.GetConfigsByNetworkName(tc.network)
			require.NoError(t, err)
			if tc.customName != "" {
				networkID = clparams.CustomNetwork
				beaconCfg.ConfigName = tc.customName
			}
			beaconCfg.DenebForkEpoch = 0
			const limit = uint64(2 * snaptype.CaplinMergeLimit)
			dirs := datadir.New(t.TempDir())
			previous := append([]byte{}, snapcfg.GetToml(tc.network)...)
			original, _ := snapcfg.KnownCfg(tc.network)
			t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(tc.network, previous, original.Local)) })
			first := snaptype.BlobSidecars.FileInfo(dirs.Snap, 0, snaptype.CaplinMergeLimit)
			newest := snaptype.BlobSidecars.FileInfo(dirs.Snap, snaptype.CaplinMergeLimit, limit)
			require.NoError(t, snapcfg.SetToml(tc.network, []byte(fmt.Sprintf("%q = \"aa\"\n", first.Name())), false))

			logger := log.New()
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
			noBlobs := func(kv.Tx, uint64) (uint64, bool, error) { return 0, false, nil }
			require.NoError(t, freezeblocks.DumpBlobsSidecar(t.Context(), store, db, 0, limit, 0, dirs, 1, noBlobs, log.LvlDebug, logger))
			require.FileExists(t, first.Path)

			deleteCalls := 0
			client := downloaderproto.NewMockDownloaderClient(gomock.NewController(t))
			client.EXPECT().Delete(gomock.Any(), gomock.Any()).AnyTimes().Do(func(context.Context, *downloaderproto.DeleteRequest, ...grpc.CallOption) {
				deleteCalls++
			})
			snDownloader := downloader.NewRpcClient(client, dirs.Snap)
			sn := openCaplinSnapshots(beaconCfg, networkID, dirs, false, logger)
			t.Cleanup(sn.Close)
			require.Equal(t, limit, sn.FrozenBlobs())
			a := antiquary.NewAntiquary(t.Context(), store, nil, nil, beaconCfg, dirs, snDownloader, db, nil, sn, nil, nil, logger, false, false, false, false, 0, nil, nil)
			require.NoError(t, a.RetireBlobSnapshotsBelow(limit, true))
			if tc.customName == "" {
				require.NoFileExists(t, first.Path)
				require.Equal(t, 1, deleteCalls)
			} else {
				require.FileExists(t, first.Path)
				require.Zero(t, deleteCalls)
			}
			require.FileExists(t, newest.Path)
		})
	}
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
