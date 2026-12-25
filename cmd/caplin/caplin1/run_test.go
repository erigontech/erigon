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
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/mdbx"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestRunCaplinServiceForgetsBlobHistoryWhenBlobPruningIsDisabled(t *testing.T) {
	if dataDir := os.Getenv("ERIGON_CAPLIN_SERVICE_CHILD"); dataDir != "" {
		dirs := datadir.Open(dataDir)
		dirs.Tmp = filepath.Join(dataDir, "file")
		require.NoError(t, os.WriteFile(dirs.Tmp, nil, 0o600))
		cfg := clparams.CaplinConfig{
			NetworkId:              clparams.NetworkType(chainspec.MainnetChainID),
			DisabledCheckpointSync: true,
			BlobPruningDisabled:    true,
		}
		err := RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
		require.ErrorIs(t, err, syscall.ENOTDIR)
		return
	}

	safeNoSync := mdbx.DefaultSafeNoSync
	mdbx.DefaultSafeNoSync = false
	t.Cleanup(func() { mdbx.DefaultSafeNoSync = safeNoSync })

	dirs := datadir.New(t.TempDir())
	_, store, closeDBs, err := OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	_, err = store.KeepHistory(t.Context(), 100_000, 20_000)
	require.NoError(t, err)
	closeDBs()

	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	child.Env = append(os.Environ(), "ERIGON_CAPLIN_SERVICE_CHILD="+dirs.DataDir, "MDBX_DURABLE=true")
	out, err := child.CombinedOutput()
	require.NoError(t, err, "%s", out)

	_, store, closeDBs, err = OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	defer closeDBs()
	sidecar := cltypes.NewBlobSidecar(0, &cltypes.Blob{}, common.Bytes48{}, common.Bytes48{},
		&cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 10_000}},
		solid.NewHashVector(cltypes.CommitmentBranchSize))
	require.NoError(t, store.WriteBlobSidecars(t.Context(), common.Hash{1}, []*cltypes.BlobSidecar{sidecar}))
	end, err := store.KeepHistory(t.Context(), 100_000, 20_000)
	require.NoError(t, err)
	require.Equal(t, uint64(20_000), end)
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
