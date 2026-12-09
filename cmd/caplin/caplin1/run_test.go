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
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
)

func TestRunCaplinServiceRefusesPQ(t *testing.T) {
	cfg := clparams.CaplinConfig{
		CustomConfigPath:       "../../../cl/clparams/testdata/pq-devnet-2/config.yaml",
		CustomGenesisStatePath: filepath.Join(t.TempDir(), "genesis.ssz"),
	}
	gloasConfig, _, err := clparams.CustomConfig(cfg.CustomConfigPath)
	require.NoError(t, err)
	gloasConfig.PQForkEpoch = math.MaxUint64
	gloasConfig.InitializeForkSchedule()
	genesis, _, err := devgenesis.BuildGenesisState("startup-test", 1, &gloasConfig, gloasConfig.MinGenesisTime, common.Hash{})
	require.NoError(t, err)
	encoded, err := genesis.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfg.CustomGenesisStatePath, encoded, 0o644))

	dirs := datadir.Open(t.TempDir())
	err = RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
	require.EqualError(t, err, "PQ support is incomplete")
	files, err := os.ReadDir(dirs.DataDir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestRunCaplinServiceRejectsUnknownNetwork(t *testing.T) {
	cfg := clparams.CaplinConfig{NetworkId: clparams.CustomNetwork}
	err := RunCaplinService(t.Context(), nil, cfg, datadir.Open(t.TempDir()), nil, nil, nil, nil)
	require.ErrorContains(t, err, "unknown Caplin network")
}
